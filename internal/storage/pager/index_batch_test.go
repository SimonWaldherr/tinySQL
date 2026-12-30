package pager

import (
	"fmt"
	"path/filepath"
	"testing"
)

func indexedPostingFixture(tb testing.TB, count, cachePages int) *PageBackend {
	tb.Helper()
	path := filepath.Join(tb.TempDir(), "postings.pages")
	writer, err := NewPageBackend(PageBackendConfig{Path: path, ArtifactBuild: true})
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() { _ = writer.Close() })
	rows := make([][]any, count+1)
	ids := make([]int, count)
	for id := range rows {
		rows[id] = []any{id, []byte{byte(id)}}
		if id < count {
			ids[id] = id
		}
	}
	err = writer.SaveTable("default", &TableData{
		Name: "events", Columns: []ColumnInfo{{Name: "id"}, {Name: "payload"}}, Rows: rows,
		Indexes: []IndexInfo{{
			Name: "by_group", Columns: []string{"id"},
			Entries: []IndexEntry{{Key: []byte("a"), RowIDs: ids}, {Key: []byte("b"), RowIDs: []int{count}}},
		}},
	})
	if err != nil {
		tb.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		tb.Fatal(err)
	}
	reader, err := NewPageBackend(PageBackendConfig{Path: path, ReadOnly: true, MaxCachePages: cachePages})
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() { _ = reader.Close() })
	return reader
}

func TestIndexRangeBatchResumesAcrossPostings(t *testing.T) {
	const count = 1100 // The posting crosses the overflow-page threshold.
	reader := indexedPostingFixture(t, count, 1)
	for _, step := range []struct {
		resume string
		skip   int
		first  int
		n      int
		next   string
		nextAt int
		done   bool
	}{
		{"", 0, 0, 2, "a", 2, false},
		{"a", 2, 2, 2, "a", 4, false},
		{"a", count - 1, count - 1, 2, "b", 1, false},
		{"b", 1, count + 1, 0, "", 0, true},
	} {
		rows, next, nextAt, done, err := reader.ScanIndexRowsRangeBatch(
			"default", "events", "by_group", nil, nil, []byte(step.resume), step.skip, 2)
		if err != nil || len(rows) != step.n || string(next) != step.next || nextAt != step.nextAt || done != step.done {
			t.Fatalf("resume %q/%d: got rows=%v next=%q/%d done=%v err=%v",
				step.resume, step.skip, rows, next, nextAt, done, err)
		}
		for i, row := range rows {
			want := step.first + i
			if row[0] != float64(want) || string(row[1].([]byte)) != string([]byte{byte(want)}) {
				t.Fatalf("row %d: %v", want, row)
			}
		}
		if stats := reader.Pager().CacheStats(); stats.PinnedPages != 0 || stats.TransientFrames != 0 {
			t.Fatalf("batch retained pinned pages: %+v", stats)
		}
	}
}

func BenchmarkIndexRangeBatchLargePosting(b *testing.B) {
	for _, count := range []int{128, 32768} {
		b.Run(fmt.Sprint(count), func(b *testing.B) {
			reader := indexedPostingFixture(b, count, 64)
			key := []byte("a")
			const limit = 32
			b.ReportAllocs()
			for b.Loop() {
				rows, _, next, done, err := reader.ScanIndexRowsRangeBatch(
					"default", "events", "by_group", key, key, key, count-limit, limit)
				if err != nil || len(rows) != limit || next != count || done || rows[0][0] != float64(count-limit) {
					b.Fatalf("rows=%d, cursor=%d, done=%v, error=%v", len(rows), next, done, err)
				}
			}
		})
	}
}

func TestFilteredIndexBatchResumesWithinPosting(t *testing.T) {
	const count = 1100
	reader := indexedPostingFixture(t, count, 1)
	include := func(key []byte) bool { return string(key) == "a" }
	var resume []byte
	var skip, seen int
	for {
		rows, next, nextSkip, done, err := reader.ScanFilteredIndexRowsRangeBatch(
			"default", "events", "by_group", nil, nil, resume, skip, 31, include)
		if err != nil {
			t.Fatal(err)
		}
		for _, row := range rows {
			if row[0] != float64(seen) {
				t.Fatalf("row %d: %v", seen, row)
			}
			seen++
		}
		if done {
			break
		}
		if nextSkip <= skip {
			t.Fatal("cursor did not advance")
		}
		resume, skip = next, nextSkip
	}
	if seen != count {
		t.Fatalf("got %d rows, want %d", seen, count)
	}
}

func TestFilteredIndexBatchIDsAcrossPostings(t *testing.T) {
	const count = 1100
	reader := indexedPostingFixture(t, count, 1)
	var dst [1024]int64
	var resume []byte
	var skip, seen int
	for {
		ids, next, nextSkip, done, err := reader.ScanFilteredIndexRowIDsBatch(
			"default", "events", "by_group", nil, nil, resume, skip, dst[:], nil)
		if err != nil {
			t.Fatal(err)
		}
		if len(ids) != min(len(dst), count+1-seen) || (len(ids) > 0 && &ids[0] != &dst[0]) {
			t.Fatalf("expected a batch in caller storage, got %d IDs at %d", len(ids), seen)
		}
		for _, id := range ids {
			if id != int64(seen) {
				t.Fatalf("ID %d: got %d", seen, id)
			}
			seen++
		}
		if stats := reader.Pager().CacheStats(); stats.PinnedPages != 0 || stats.TransientFrames != 0 {
			t.Fatalf("batch retained pages: %+v", stats)
		}
		if done {
			break
		}
		resume, skip = next, nextSkip
	}
	if seen != count+1 {
		t.Fatalf("got %d IDs, want %d", seen, count+1)
	}
}
