package engine

import (
	"fmt"
	"math"
	"reflect"
	"testing"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

func TestRAGContextExpansionPreservesExactBigintDocuments(t *testing.T) {
	for _, pair := range [][2]int64{
		{1 << 53, 1<<53 + 1},
		{-1 << 53, -1<<53 - 1},
		{math.MaxInt64 - 1, math.MaxInt64},
		{math.MinInt64, math.MinInt64 + 1},
	} {
		t.Run(fmt.Sprint(pair), func(t *testing.T) {
			table := storage.NewTable("exact_context_ids", []storage.Column{
				{Name: "doc", Type: storage.IntType}, {Name: "chunk", Type: storage.IntType}, {Name: "body", Type: storage.TextType},
			}, false)
			for doc, id := range pair {
				for chunk := range 3 {
					table.Rows = append(table.Rows, []any{id, chunk, fmt.Sprintf("document-%d/chunk-%d", doc, chunk)})
				}
			}
			source := ragSourceFromTable("default", table)
			hits := ragSource{cols: []string{"doc", "chunk"}, rows: []Row{
				{"doc": pair[0], "chunk": 1}, {"doc": pair[1], "chunk": 1},
			}}
			result := ragExpandContextFrom(source, hits, "doc", "chunk", "doc", "chunk", 1, 1)
			if len(result.Rows) != 6 {
				t.Fatalf("two documents with three neighbors each produced %d rows: %v", len(result.Rows), result.Rows)
			}
			for i, row := range result.Rows {
				if row["doc"] != pair[i/3] || row["chunk"] != i%3 || row["_context_hits"] != 1 {
					t.Errorf("context %d mixed document identity or provenance: %v", i, row)
				}
			}
		})
	}
}

func TestRAGContextNumericIdentityColdAndWarm(t *testing.T) {
	const bigID int64 = 1 << 53
	table := storage.NewTable("numeric_context_ids", []storage.Column{
		{Name: "doc", Type: storage.IntType}, {Name: "chunk", Type: storage.IntType},
	}, false)
	table.Rows = [][]any{
		{int64(7), 0}, {int(7), 1}, {float64(7), 2}, {float64(7.5), 1},
		{bigID, 0}, {float64(bigID), 1}, {bigID + 1, 2},
		{int64(math.MaxInt64), 0}, {float64(0x1p63), 1},
		{int64(math.MinInt64), 0}, {float64(-0x1p63), 1},
		{int(0), 0}, {math.Copysign(0, -1), 1}, {float64(0), 2},
	}
	source := ragSourceFromTable("default", table)
	t.Cleanup(func() { purgeRAGContextCachesFor("default", table.Name) })
	for _, tc := range []struct {
		id   any
		rows []int
	}{
		{7, []int{0, 1, 2}}, {int64(7), []int{0, 1, 2}}, {float64(7), []int{0, 1, 2}},
		{7.5, []int{3}}, {bigID, []int{4, 5}}, {float64(bigID), []int{4, 5}},
		{bigID + 1, []int{6}}, {int64(math.MaxInt64), []int{7}}, {float64(0x1p63), []int{8}},
		{int64(math.MinInt64), []int{9, 10}}, {math.Copysign(0, -1), []int{11, 12, 13}},
	} {
		purgeRAGContextCachesFor("default", table.Name)
		cold := ragFindContextRows(source, "doc", "chunk", tc.id, 1, 1, 1)
		getRAGContextIndex(source, "doc", "chunk")
		warm := ragFindContextRows(source, "doc", "chunk", tc.id, 1, 1, 1)
		for _, matches := range [][]ragContextRow{cold, warm} {
			actual := make([]int, len(matches))
			for i, match := range matches {
				actual[i] = match.sourceRow
			}
			if !reflect.DeepEqual(actual, tc.rows) {
				t.Errorf("document %T(%v): matched rows %v, want %v", tc.id, tc.id, actual, tc.rows)
			}
		}
	}
}

func TestRAGContextExpansionDeduplicatesMatchingRepresentations(t *testing.T) {
	table := storage.NewTable("mixed_context_ids", []storage.Column{
		{Name: "doc", Type: storage.TextType}, {Name: "chunk", Type: storage.IntType},
	}, false)
	table.Rows = [][]any{{int64(7), 0}, {float64(7), 1}, {"Doc", 0}, {"doc", 0}}
	source := ragSourceFromTable("default", table)
	t.Cleanup(func() { purgeRAGContextCachesFor("default", table.Name) })
	hits := ragSource{cols: []string{"doc", "chunk"}, rows: []Row{
		{"doc": int(7), "chunk": 1}, {"doc": float64(7), "chunk": 1},
		{"doc": "Doc", "chunk": 0}, {"doc": "doc", "chunk": 0},
	}}
	rows := ragExpandContextFrom(source, hits, "doc", "chunk", "doc", "chunk", 1, 0).Rows
	if len(rows) != len(table.Rows) {
		t.Fatalf("got %d rows, want %d", len(rows), len(table.Rows))
	}
	for i, row := range rows {
		count := 1
		if i < 2 {
			count = 2
		}
		if row["doc"] != table.Rows[i][0] || row["chunk"] != table.Rows[i][1] || row["_context_hits"] != count {
			t.Errorf("context %d changed source values, identity, or provenance: %v", i, row)
		}
	}
}

func TestRAGContextExpansionMergesDuplicatePositions(t *testing.T) {
	source := ragSource{cols: []string{"doc", "chunk", "body"}, rows: []Row{
		{"doc": int64(7), "chunk": 1, "body": "first at position 1"},
		{"doc": float64(7), "chunk": 2, "body": "position 2"},
		{"doc": float64(7), "chunk": 1, "body": "second at position 1"},
		{"doc": int64(8), "chunk": 1, "body": "other document"},
	}}
	hits := ragSource{cols: []string{"doc", "chunk", "_rrf_rank"}, rows: []Row{
		{"doc": int64(7), "chunk": 1, "_rrf_rank": 9},
		{"doc": float64(7), "chunk": 2, "_rrf_rank": 2},
		{"doc": int64(8), "chunk": 1, "_rrf_rank": 2},
	}}
	got := ragExpandContextFrom(source, hits, "doc", "chunk", "doc", "chunk", 1, 1).Rows
	want := []Row{
		{"doc": int64(7), "chunk": 1, "body": "first at position 1", "_hit_rank": 2, "_context_offset": -1, "_context_rank": 1, "_context_hits": 4},
		{"doc": float64(7), "chunk": 2, "body": "position 2", "_hit_rank": 2, "_context_offset": 0, "_context_rank": 2, "_context_hits": 2},
		{"doc": int64(8), "chunk": 1, "body": "other document", "_hit_rank": 2, "_context_offset": 0, "_context_rank": 3, "_context_hits": 1},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("expanded rows = %v, want %v", got, want)
	}
}

func TestRAGContextBinaryIdentityColdAndWarm(t *testing.T) {
	table := storage.NewTable("binary_context_ids", []storage.Column{
		{Name: "doc", Type: storage.BlobType}, {Name: "chunk", Type: storage.IntType},
	}, false)
	table.Rows = [][]any{
		{[]byte{0, 0xff}, 2}, {[]byte{0, 0xfe}, 1}, {[]byte{0, 0xff}, 0},
		{string([]byte{0, 0xff}), 1}, {[]byte(nil), 0}, {[]byte{}, 1},
	}
	source := ragSourceFromTable("default", table)
	t.Cleanup(func() { purgeRAGContextCachesFor("default", table.Name) })
	for _, tc := range []struct {
		id   []byte
		rows []int
	}{
		{[]byte{0, 0xff}, []int{2, 0}}, {[]byte{0, 0xfe}, []int{1}}, {nil, []int{4, 5}},
	} {
		purgeRAGContextCachesFor("default", table.Name)
		cold := ragFindContextRows(source, "doc", "chunk", tc.id, 1, 1, 1)
		getRAGContextIndex(source, "doc", "chunk")
		warm := ragFindContextRows(source, "doc", "chunk", tc.id, 1, 1, 1)
		for _, matches := range [][]ragContextRow{cold, warm} {
			actual := make([]int, len(matches))
			for i, match := range matches {
				actual[i] = match.sourceRow
			}
			if !reflect.DeepEqual(actual, tc.rows) {
				t.Errorf("document %x: matched rows %v, want %v", tc.id, actual, tc.rows)
			}
		}
	}
}

func TestRAGContextBinaryIndexOwnsKeys(t *testing.T) {
	first, second := []byte{0, 0xff}, []byte{0, 0xff}
	source := ragSource{cols: []string{"doc", "chunk"}, rows: []Row{
		{"doc": first, "chunk": 1},
		{"doc": second, "chunk": 0},
	}}
	index := ragBuildContextIndex(source, "doc", "chunk")
	first[0], second[0] = 2, 1
	want := []ragContextRow{{sourceRow: 1, chunkIndex: 0}, {sourceRow: 0, chunkIndex: 1}}
	if got := index.find([]byte{0, 0xff}, 0, 0, 1); !reflect.DeepEqual(got, want) {
		t.Fatalf("document key changed with the input buffers: got %v, want %v", got, want)
	}
}

func TestRAGContextExpansionKeepsBinaryDocumentsSeparate(t *testing.T) {
	first, second := []byte{0, 0xff}, []byte{0, 0xfe}
	source := ragSource{cols: []string{"doc", "chunk"}, rows: []Row{
		{"doc": first, "chunk": 1},
		{"doc": second, "chunk": 1},
	}}
	hits := ragSource{cols: source.cols, rows: []Row{
		{"doc": first, "chunk": 1},
		{"doc": second, "chunk": 1},
		{"doc": append([]byte(nil), first...), "chunk": 1},
	}}
	rows := ragExpandContextFrom(source, hits, "doc", "chunk", "doc", "chunk", 0, 0).Rows
	if len(rows) != 2 || !reflect.DeepEqual(rows[0]["doc"], first) || rows[0]["_context_hits"] != 2 ||
		!reflect.DeepEqual(rows[1]["doc"], second) || rows[1]["_context_hits"] != 1 {
		t.Fatalf("binary document identity or hit count collapsed: %v", rows)
	}
}

func TestRAGContextNumericIdentityOrdering(t *testing.T) {
	ordered := []any{
		math.Inf(-1), int64(math.MinInt64), -7.5, int64(-7), 0, 7, 7.5,
		int64(1 << 53), int64(1<<53 + 1), int64(math.MaxInt64), float64(0x1p63), math.Inf(1),
	}
	for i, left := range ordered {
		for j, right := range ordered {
			got := ragContextKeyLess(ragContextIdentity(left, 1), ragContextIdentity(right, 1))
			if got != (i < j) {
				t.Errorf("%T(%v) < %T(%v) = %v, want %v", left, left, right, right, got, i < j)
			}
		}
	}
	for _, pair := range [][2]any{{7, int64(7)}, {int64(7), float64(7)}, {0, math.Copysign(0, -1)}, {int64(math.MinInt64), float64(-0x1p63)}} {
		if !ragContextDocumentsEqual(pair[0], pair[1]) || ragContextIdentity(pair[0], 1) != ragContextIdentity(pair[1], 1) {
			t.Errorf("equivalent IDs have different identities: %v", pair)
		}
	}
}
