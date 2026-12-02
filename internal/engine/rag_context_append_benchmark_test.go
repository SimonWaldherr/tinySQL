package engine

import (
	"encoding/binary"
	"fmt"
	"strconv"
	"testing"
	"unsafe"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

// Measure the first context lookup after a small ingestion batch. Resetting
// the prior cache entry outside the timer keeps the corpus size fixed and
// excludes ingestion itself from the serving-path measurement.
func BenchmarkRAGContextIndexAfterAppend(b *testing.B) {
	for _, count := range []int{1200, 12000} {
		b.Run(fmt.Sprintf("rows=%d", count), func(b *testing.B) {
			table := storage.NewTable("append_context", []storage.Column{
				{Name: "doc", Type: storage.TextType}, {Name: "chunk", Type: storage.IntType},
			}, false)
			for i := range count {
				table.Rows = append(table.Rows, []any{fmt.Sprintf("doc-%d", i/12), i % 12})
			}
			table.Version++
			base := ragSourceFromTable("default", table)
			getRAGContextIndex(base, "doc", "chunk")
			key := ragContextCacheKey(base, "doc", "chunk")
			ragContextIndexCacheMu.RLock()
			entry := ragContextIndexCache[key]
			ragContextIndexCacheMu.RUnlock()
			b.Cleanup(func() { purgeRAGContextCachesFor("default", table.Name) })
			for i := range 12 {
				table.Rows = append(table.Rows, []any{"doc-0", 12 + i})
			}
			table.Version++
			source := ragSourceFromTable("default", table)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				b.StopTimer()
				ragContextIndexCacheMu.Lock()
				putRAGContextCacheEntryLocked(key, entry)
				ragContextIndexCacheMu.Unlock()
				b.StartTimer()
				index := getRAGContextIndex(source, "doc", "chunk")
				if len(index.find("doc-0", 12, 0, 11)) != 12 {
					b.Fatal("appended neighbors missing")
				}
			}
		})
	}
}

// Measure chunk-slice capacity separately from tables and directory maps.
func BenchmarkRAGContextIndexMemory(b *testing.B) {
	benchmarkRAGContextIndexMemory(b, false)
}

func BenchmarkRAGContextBinaryIndexMemory(b *testing.B) {
	benchmarkRAGContextIndexMemory(b, true)
}

func benchmarkRAGContextIndexMemory(b *testing.B, binaryIDs bool) {
	const docs, chunks = 4000, 5
	idType := storage.TextType
	if binaryIDs {
		idType = storage.BlobType
	}
	table := storage.NewTable("context_index_memory", []storage.Column{
		{Name: "doc", Type: idType},
		{Name: "chunk", Type: storage.IntType},
	}, false)
	for d := range docs {
		var id any
		if binaryIDs {
			blob := make([]byte, 16)
			binary.BigEndian.PutUint64(blob[8:], uint64(d))
			id = blob
		} else {
			id = "doc-" + strconv.Itoa(d)
		}
		for c := range chunks {
			table.Rows = append(table.Rows, []any{id, chunks - c - 1})
		}
	}
	source := ragSourceFromTable("default", table)
	b.ReportAllocs()
	var index ragContextIndex
	for b.Loop() {
		index = ragBuildContextIndex(source, "doc", "chunk")
	}
	chunkBytes := 0
	for _, group := range index.byDocument {
		chunkBytes += cap(group) * int(unsafe.Sizeof(ragContextRow{}))
	}
	b.ReportMetric(float64(chunkBytes), "chunk_B")
}

func BenchmarkRAGContextIndexExtendLargeDocument(b *testing.B) {
	const oldChunks, newChunks = 32768, 12
	for _, sample := range []struct {
		name  string
		start int
	}{
		{"ordered", oldChunks},
		{"overlap", oldChunks / 2},
	} {
		b.Run(sample.name, func(b *testing.B) {
			table := storage.NewTable("large_document", []storage.Column{
				{Name: "doc", Type: storage.TextType},
				{Name: "chunk", Type: storage.IntType},
			}, false)
			for i := range oldChunks {
				table.Rows = append(table.Rows, []any{"doc", i})
			}
			previous := ragBuildContextIndex(ragSourceFromTable("default", table), "doc", "chunk")
			for i := range newChunks {
				table.Rows = append(table.Rows, []any{"doc", sample.start + i})
			}
			source := ragSourceFromTable("default", table)
			b.ReportAllocs()
			for b.Loop() {
				index := ragExtendContextIndex(previous, source, "doc", "chunk", oldChunks)
				if got := len(index.find("doc", 0, 0, oldChunks+newChunks)); got != oldChunks+newChunks {
					b.Fatalf("got %d chunks", got)
				}
			}
		})
	}
}
