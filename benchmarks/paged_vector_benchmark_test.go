package benchmarks

import (
	"encoding/binary"
	"math"
	"math/rand"
	"os"
	"runtime"
	"strings"
	"testing"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

// Build in bounded batches so opening the source fixture does not require
// a resident copy of the vectors. Measure the SQL read through database/sql.
func BenchmarkPagedVectorSearch(b *testing.B) {
	count, dims := 65536, 384
	if os.Getenv("TINYSQL_BENCH_MILLION") == "1" {
		count, dims = 1_000_000, 64
	}
	dir := b.TempDir()
	builder, err := storage.OpenPagedArtifactBuilder(dir, 8<<20, 0)
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = builder.Close() })
	table := storage.NewTable("chunks", []storage.Column{
		{Name: "id", Type: storage.IntType},
		{Name: "body", Type: storage.TextType},
		{Name: "embedding", Type: storage.BlobType},
	}, false)
	if err := builder.Backend().SaveTable("default", table); err != nil {
		b.Fatal(err)
	}
	rng := rand.New(rand.NewSource(42))
	const batch = 1024
	rows := make([][]any, batch)
	text := strings.Repeat("x", 256)
	for i := range rows {
		rows[i] = []any{nil, text, make([]byte, dims*4)}
	}
	var probes [8][]byte
	for start := 0; start < count; start += batch {
		block := rows[:min(count-start, batch)]
		for i, row := range block {
			id := start + i
			row[0] = id
			blob := row[2].([]byte)
			for j := range dims {
				binary.LittleEndian.PutUint32(blob[4*j:], math.Float32bits(float32(rng.Intn(255)-127)))
			}
			if id < len(probes) {
				probes[id] = append([]byte(nil), blob...)
			}
		}
		if ok, err := builder.AppendRowsFast("default", table.Name, block); !ok || err != nil {
			b.Fatalf("append: %t %v", ok, err)
		}
	}
	if err := builder.Close(); err != nil {
		b.Fatal(err)
	}
	db := openParity(b, "tinysql", "file:"+dir+"?mode=paged_index&read_only=1&max_memory_bytes=2MiB")
	stmt, err := db.Prepare("SELECT id FROM VEC_SEARCH('chunks','embedding',?,10) ORDER BY _vec_rank")
	if err != nil {
		b.Fatal(err)
	}
	defer stmt.Close()
	runtime.GC()
	b.ReportAllocs()
	i := 0
	cpu := benchmarkCPUTime()
	for b.Loop() {
		probe := i % len(probes)
		result, err := stmt.Query(probes[probe])
		if err != nil {
			b.Fatal(err)
		}
		n := 0
		for result.Next() {
			var id int
			if err := result.Scan(&id); err != nil || n == 0 && id != probe {
				b.Fatalf("probe %d: id=%d err=%v", probe, id, err)
			}
			n++
		}
		err = result.Err()
		if closeErr := result.Close(); err != nil || closeErr != nil || n != 10 {
			b.Fatalf("read %d hits: %v %v", n, err, closeErr)
		}
		i++
	}
	reportRetrievalCPU(b, cpu)
	if rss := benchmarkPeakRSSBytes(); rss > 0 {
		b.ReportMetric(float64(rss)/(1<<20), "peak-MiB")
	}
	b.ReportMetric(float64(count), "vectors")
}
