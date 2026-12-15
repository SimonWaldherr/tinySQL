package engine

import (
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

func TestRAGIndexedAllowedIDs(t *testing.T) {
	for _, columns := range [][]string{{"doc"}, {"doc", "chunk"}} {
		t.Run(strings.Join(columns, "_"), func(t *testing.T) {
			table := storage.NewTable("chunks", []storage.Column{
				{Name: "doc", Type: storage.TextType},
				{Name: "chunk", Type: storage.IntType},
			}, false)
			table.Rows = [][]any{{"doc1", 2}, {"doc10", 1}, {"doc2", 1}, {"doc1", 1}}
			if err := table.CreateSecondaryIndex("by_doc", columns, false); err != nil {
				t.Fatal(err)
			}
			rows, err := ragRowsForAllowedIDs(table, "doc", 0, []any{"doc1"})
			if err != nil || !slices.Equal(rows, []int{0, 3}) {
				t.Fatalf("doc1 rows = %v, err = %v", rows, err)
			}
			rows[0] = 1 // Mutating the result must leave the index intact.
			rows, err = ragRowsForAllowedIDs(table, "doc", 0, []any{"doc2", "missing", "doc1", "doc2"})
			if err != nil {
				t.Fatal(err)
			}
			if got := ragNormalizeRowIDs(len(table.Rows), rows); !slices.Equal(got, []int{0, 2, 3}) {
				t.Fatalf("allowed rows = %v, want [0 2 3]", got)
			}
		})
	}
}

func BenchmarkRAGIndexedAllowedIDs(b *testing.B) {
	table := storage.NewTable("chunks", []storage.Column{{Name: "id", Type: storage.TextType}}, false)
	table.Rows = make([][]any, 16_384)
	for i := range table.Rows {
		table.Rows[i] = []any{"chunk-" + strconv.Itoa(i)}
	}
	if err := table.CreateSecondaryIndex("by_id", []string{"id"}, true); err != nil {
		b.Fatal(err)
	}
	values := make([]any, 512)
	for i := range values {
		values[i] = table.Rows[i*1031%len(table.Rows)][0]
	}
	b.ReportAllocs()
	for b.Loop() {
		rows, err := ragRowsForAllowedIDs(table, "id", 0, values)
		if err != nil || len(rows) != len(values) {
			b.Fatalf("matched %d IDs, err = %v", len(rows), err)
		}
	}
}
