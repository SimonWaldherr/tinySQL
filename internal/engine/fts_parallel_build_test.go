package engine

import (
	"fmt"
	"math"
	"reflect"
	"runtime"
	"strings"
	"testing"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

func ftsParallelBuildCorpus(rows int) *storage.Table {
	table := storage.NewTable("fts_parallel", nil, false)
	words := []string{"Alpha", "beta", "gamma", "running", "runner", "the", "and", "Vector", "search", "café", "漢字", "x"}
	for i := 0; i < rows; i++ {
		var sb strings.Builder
		for j := 0; j < i%17; j++ {
			sb.WriteString(words[(i*7+j*3)%len(words)])
			sb.WriteByte(' ')
		}
		// Terms that first appear late, and only in some chunks.
		if i%97 == 0 {
			fmt.Fprintf(&sb, "rare%d ", i/97)
		}
		var second any = fmt.Sprintf("Doc%d", i%500)
		switch i % 11 {
		case 3:
			second = nil
		case 5:
			second = i
		case 7:
			second = ""
		}
		table.Rows = append(table.Rows, []any{sb.String(), second})
	}
	return table
}

// ftsFreshIndexFor mirrors ftsExtendPersistent's setup for a fresh index.
func ftsFreshIndexFor(table *storage.Table) *storage.FTSIndex {
	return &storage.FTSIndex{
		PostingBlocks: make(map[string][]storage.FTSPostingBlock),
		PostingCounts: make(map[string][]int32),
		Postings:      make(map[string][]int32),
		TermIDs:       make(map[string]int32),
		Docs:          make([]storage.FTSDocument, len(table.Rows)),
	}
}

func ftsSequentialBuild(table *storage.Table, cols []int) *storage.FTSIndex {
	prev := runtime.GOMAXPROCS(1)
	defer runtime.GOMAXPROCS(prev)
	index := &storage.FTSIndex{}
	ftsExtendPersistent(table, cols, index)
	return index
}

func TestFTSParallelBuildMatchesSequential(t *testing.T) {
	// Sizes from the packed-build minimum (ftsDensePostingMinRows) up; the
	// parallel path only ever replaces that branch.
	for _, rows := range []int{ftsDensePostingMinRows, 65, 3000, 10007} {
		table := ftsParallelBuildCorpus(rows)
		for _, cols := range [][]int{{0}, {0, 1}, {1, 0, 1}} {
			want := ftsSequentialBuild(table, cols)
			// The verified flag and the term-name table are maintenance caches of
			// the live object, not part of the built structure.
			want.SetVerified(false)
			want.SetTermNames(nil)
			for _, workers := range []int{2, 3, 7, 16} {
				got := ftsFreshIndexFor(table)
				ftsBuildFreshParallel(table, cols, got, workers)
				got.Format = want.Format
				got.Version, got.StructVersion, got.BuiltRows = want.Version, want.StructVersion, want.BuiltRows
				if !reflect.DeepEqual(got, want) {
					t.Fatalf("rows=%d cols=%v workers=%d: parallel index differs from sequential build", rows, cols, workers)
				}
			}
		}
	}
}

func TestFTSParallelPackedTermRunsMatchSequential(t *testing.T) {
	const rows = 3073
	table := storage.NewTable("fts_packed_terms", nil, false)
	for i := range rows {
		counts := []int{0, 3, 63, 64, 120, 255, 256, 511}
		n := counts[i%len(counts)]
		text := strings.Repeat("alpha ", n)
		if n > 1 && n != 255 {
			// Change the first term across chunks to exercise local ID remaps.
			text = fmt.Sprintf("column%d ", i/1024) + strings.Repeat("alpha ", n-2) + "beta"
		}
		table.Rows = append(table.Rows, []any{text})
	}
	cols := []int{0}
	want := ftsSequentialBuild(table, cols)
	want.SetVerified(false)
	want.SetTermNames(nil)
	for _, workers := range []int{2, 3} {
		got := ftsFreshIndexFor(table)
		ftsBuildFreshParallel(table, cols, got, workers)
		got.Format = want.Format
		got.Version, got.StructVersion, got.BuiltRows = want.Version, want.StructVersion, want.BuiltRows
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("workers=%d: packed term runs differ from sequential build", workers)
		}
	}
}

func TestFTSParallelHandlesWideTokenIDs(t *testing.T) {
	var text strings.Builder
	for i := 0; i <= math.MaxUint16; i++ {
		fmt.Fprintf(&text, " term%d", i)
	}
	for _, tc := range []struct{ name, first, last string }{
		{"promote staged tokens", "prefix prefix", "prefix term65535 term65534"},
		{"stage a wide prefix", "prefix", "prefix term65535 term65534"},
		{"all distinct", "prefix", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			table := storage.NewTable("fts_wide_token_ids", nil, false)
			table.Rows = [][]any{
				{tc.first}, {text.String()}, {tc.last},
				{"term65535 another"}, {"another term65534"},
			}
			cols := []int{0}
			want := ftsSequentialBuild(table, cols)
			want.SetVerified(false)
			want.SetTermNames(nil)
			got := ftsFreshIndexFor(table)
			ftsBuildFreshParallel(table, cols, got, 2)
			got.Format = want.Format
			got.Version, got.StructVersion, got.BuiltRows = want.Version, want.StructVersion, want.BuiltRows
			if !reflect.DeepEqual(got, want) {
				t.Fatal("wide token IDs differ from sequential build")
			}
		})
	}
}

func TestFTSParallelTokenizeWrapsRowStamps(t *testing.T) {
	const start = 3
	rows := make([][]any, start+math.MaxUint16+2)
	rows[start] = []any{"alpha alpha"}
	rows[start+math.MaxUint16-1] = []any{"beta beta"}
	rows[start+math.MaxUint16] = []any{"alpha alpha gamma"}
	rows[start+math.MaxUint16+1] = []any{"alpha gamma beta"}
	table := &storage.Table{Rows: rows}
	index := ftsFreshIndexFor(table)
	ftsBuildFreshParallel(table, []int{0}, index, 1)
	for i, want := range []int32{1, 2, 3} {
		row := start + math.MaxUint16 - 1 + i
		if got := index.Docs[row].TermCount; got != want {
			t.Fatalf("row %d: distinct terms = %d, want %d", row, got, want)
		}
	}
}

// The parallel build is what ftsExtendPersistent now produces for large fresh
// indexes; extending it append-only must match a sequential fresh build too.
func TestFTSParallelBuildExtendsLikeSequential(t *testing.T) {
	if runtime.GOMAXPROCS(0) < 2 {
		t.Skip("needs GOMAXPROCS >= 2 to take the parallel path")
	}
	table := ftsParallelBuildCorpus(6000)
	cols := []int{0, 1}
	full := ftsParallelBuildCorpus(6100)
	extended := &storage.FTSIndex{}
	ftsExtendPersistent(table, cols, extended)
	table.Rows = full.Rows
	table.Version++
	ftsExtendPersistent(table, cols, extended)
	want := ftsSequentialBuild(table, cols)
	if !reflect.DeepEqual(extended.Docs, want.Docs) || !reflect.DeepEqual(extended.Postings, want.Postings) ||
		!reflect.DeepEqual(extended.PostingCounts, want.PostingCounts) || !reflect.DeepEqual(extended.TermIDs, want.TermIDs) ||
		!reflect.DeepEqual(extended.DocTokenIDs, want.DocTokenIDs) || !reflect.DeepEqual(extended.DocTermIDs, want.DocTermIDs) ||
		extended.NumDocs != want.NumDocs || extended.TotalDocLen != want.TotalDocLen {
		t.Fatal("append-only extension of a parallel build differs from a sequential fresh build")
	}
}

func BenchmarkFTSRunChunks(b *testing.B) {
	for _, workers := range []int{1, 2, 8} {
		b.Run(fmt.Sprintf("workers=%d", workers), func(b *testing.B) {
			chunks := make([]ftsBuildChunk, workers)
			fn := func(c *ftsBuildChunk) { c.numDocs++ }
			b.ReportAllocs()
			for b.Loop() {
				ftsRunChunks(chunks, fn)
			}
		})
	}
}

func ftsHighDistinctRows(terms int) [][]any {
	const tokensPerRow = 64
	rows := make([][]any, 0, (terms+tokensPerRow-1)/tokensPerRow)
	for start := 0; start < terms; start += tokensPerRow {
		var text strings.Builder
		for term := start; term < min(start+tokensPerRow, terms); term++ {
			fmt.Fprintf(&text, " term%d", term)
		}
		rows = append(rows, []any{text.String()})
	}
	return rows
}

func BenchmarkFTSParallelHighDistinctTokens(b *testing.B) {
	for _, terms := range []int{math.MaxUint16 + 1, math.MaxUint16 + 2} {
		b.Run(fmt.Sprint(terms), func(b *testing.B) {
			rows := ftsHighDistinctRows(terms)
			cols := []int{0}
			b.ReportAllocs()
			for b.Loop() {
				chunk := ftsBuildChunk{hi: len(rows)}
				chunk.tokenize(rows, cols)
				if len(chunk.names) != terms {
					b.Fatalf("got %d distinct terms, want %d", len(chunk.names), terms)
				}
			}
		})
	}
}

func BenchmarkFTSParallelHighDistinctBuild(b *testing.B) {
	for _, terms := range []int{math.MaxUint16 + 1, math.MaxUint16 + 2} {
		b.Run(fmt.Sprint(terms), func(b *testing.B) {
			rows := ftsHighDistinctRows(terms)
			// Two chunks with the same dictionary still assign local IDs and
			// fill their respective document segments independently.
			table := &storage.Table{Rows: append(rows, rows...)}
			cols := []int{0}
			b.ReportAllocs()
			for b.Loop() {
				index := ftsFreshIndexFor(table)
				ftsBuildFreshParallel(table, cols, index, 2)
				if len(index.TermIDs) != terms {
					b.Fatalf("got %d distinct terms, want %d", len(index.TermIDs), terms)
				}
			}
		})
	}
}

func TestFTSRunChunksWaitsBeforePropagatingPanic(t *testing.T) {
	for _, panicChunk := range []int{0, 2} {
		chunks := make([]ftsBuildChunk, 3)
		for i := range chunks {
			chunks[i].lo = i
		}
		var recovered any
		func() {
			defer func() { recovered = recover() }()
			ftsRunChunks(chunks, func(c *ftsBuildChunk) {
				if c.lo == panicChunk {
					panic("chunk failed")
				}
				c.numDocs = 1
			})
		}()
		if recovered != "chunk failed" {
			t.Fatalf("lost panic from chunk %d: %v", panicChunk, recovered)
		}
		for i := range chunks {
			if i != panicChunk && chunks[i].numDocs != 1 {
				t.Fatalf("panic returned before chunk %d finished", i)
			}
		}
	}
}
