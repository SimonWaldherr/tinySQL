package benchmarks

import (
	"database/sql"
	"encoding/binary"
	"fmt"
	"math"
	"math/rand"
	"os"
	"runtime"
	"strconv"
	"testing"
	"time"
)

const packedDimensions = 64

type cosineHit struct {
	id       int
	distance float64
}

type cosinePage [10]cosineHit

func (p *cosinePage) offer(id int, distance float64) {
	// Both scans visit increasing IDs. Equal distances keep the earlier ID.
	i := len(p) - 1
	if p[i].distance <= distance {
		return
	}
	for i > 0 && distance < p[i-1].distance {
		p[i] = p[i-1]
		i--
	}
	p[i] = cosineHit{id, distance}
}

func emptyCosinePage() (p cosinePage) {
	for i := range p {
		p[i].distance = math.Inf(1)
	}
	return p
}

type cosineProbe struct {
	input  []byte
	values [packedDimensions]float64
	norm   float64
	want   cosinePage
}

// Integer components are exactly representable in float32. All dot products
// and squared norms are exact in float64 regardless of accumulation order.
func packedSample(rng *rand.Rand) (v [packedDimensions]float64, norm float64) {
	for i := range v {
		v[i] = float64(rng.Intn(255) - 127)
		norm += v[i] * v[i]
	}
	return v, math.Sqrt(norm)
}

// BenchmarkMillionCosine uses a column larger than the default 256 MiB
// decoded cache. Plain SQLite streams BLOBs to a Go top-k scorer.
func BenchmarkMillionCosine(b *testing.B) {
	benchmarkMillionVector(b, "flat", "cosine")
}

// Measure the first IVF lookup separately and compare its pages with
// exhaustive top tens computed while loading the same million vectors.
func BenchmarkMillionIVFCosine(b *testing.B) {
	benchmarkMillionVector(b, "ivf", "cosine")
}

// Retain the graph across all probes. An undersized cache can force a
// complete rebuild on each request.
func BenchmarkMillionHNSWCosine(b *testing.B) {
	budget, err := strconv.ParseUint(os.Getenv("TINYSQL_RAG_CACHE_HNSW_BYTES"), 10, 64)
	if err != nil || budget < 512<<20 {
		b.Skip("set TINYSQL_RAG_CACHE_HNSW_BYTES=536870912 for the million-node graph")
	}
	benchmarkMillionVector(b, "hnsw", "cosine")
}

func BenchmarkMillionDot(b *testing.B) {
	benchmarkMillionVector(b, "flat", "dot")
}

func BenchmarkMillionL2(b *testing.B) {
	benchmarkMillionVector(b, "flat", "l2")
}

func benchmarkMillionVector(b *testing.B, mode, metric string) {
	approximate := mode != "flat"
	for _, e := range []struct{ name, driver, dsn string }{
		{"tinySQL", "tinysql", "mem://?tenant=default"},
		{"SQLite-Go", "sqlite", ":memory:"},
	} {
		if (approximate || metric != "cosine") && e.driver == "sqlite" {
			continue
		}
		b.Run(e.name, func(b *testing.B) {
			db := openParity(b, e.driver, e.dsn)
			mustExec(b, db, "CREATE TABLE items (id INT, embedding BLOB)")
			rng := rand.New(rand.NewSource(769))
			// Use the same probe count in both modes. The corpus continues
			// from this random stream immediately after the last query.
			var probes [16]cosineProbe
			for i := range probes {
				p := &probes[i]
				p.values, p.norm = packedSample(rng)
				p.input, p.want = vectorBlob(p.values[:]), emptyCosinePage()
			}
			loadRetrievalRows(b, db, "(?,?)", func(args []any, id int) []any {
				v, norm := packedSample(rng)
				for i := range probes {
					p := &probes[i]
					var distance float64
					if metric == "l2" {
						for j, x := range v {
							delta := x - p.values[j]
							distance += delta * delta
						}
						distance = math.Sqrt(distance)
					} else {
						var dot float64
						for j, x := range v {
							dot += x * p.values[j]
						}
						distance = -dot
						if metric == "cosine" {
							distance = 1 - dot/(norm*p.norm)
						}
					}
					p.want.offer(id, distance)
				}
				return append(args, id, vectorBlob(v[:]))
			})

			query := fmt.Sprintf("SELECT id, _vec_distance FROM VEC_SEARCH('items','embedding',?,10,'%s','%s') ORDER BY _vec_rank", metric, mode)
			if e.driver == "sqlite" {
				query = "SELECT id, embedding FROM items ORDER BY rowid"
			}
			stmt, err := db.Prepare(query)
			if err != nil {
				b.Fatal(err)
			}
			defer stmt.Close()
			run := func(p *cosineProbe) cosinePage {
				var rows *sql.Rows
				var err error
				if e.driver == "sqlite" {
					rows, err = stmt.Query()
				} else {
					rows, err = stmt.Query(p.input)
				}
				if err != nil {
					b.Fatal(err)
				}
				defer rows.Close()
				page := emptyCosinePage()
				var id, n int
				var raw sql.RawBytes
				for rows.Next() {
					if e.driver == "sqlite" {
						if err := rows.Scan(&id, &raw); err != nil {
							b.Fatal(err)
						}
						if len(raw) != 4*packedDimensions {
							b.Fatal("unexpected embedding width")
						}
						var dot, sum float64
						for j, q := range p.values[:] {
							x := float64(math.Float32frombits(binary.LittleEndian.Uint32(raw[4*j:])))
							dot += x * q
							sum += x * x
						}
						page.offer(id, 1-dot/(math.Sqrt(sum)*p.norm))
					} else {
						if n >= len(page) {
							b.Fatal("too many hits")
						}
						if err := rows.Scan(&page[n].id, &page[n].distance); err != nil {
							b.Fatal(err)
						}
					}
					n++
				}
				if err := rows.Err(); err != nil {
					b.Fatal(err)
				}
				if e.driver == "sqlite" && n != 1_000_000 || e.driver != "sqlite" && n != len(page) {
					b.Fatalf("unexpected row count %d", n)
				}
				return page
			}
			check := func(p *cosineProbe) {
				if page := run(p); page != p.want {
					b.Fatalf("got %v, want %v", page, p.want)
				}
			}
			var allocated uint64
			var retained int64
			var cold time.Duration
			var coldCPU int64
			var recalled int
			if approximate {
				// Compare live heap before and after the first request separately
				// from cumulative allocations. Both collections are outside timing.
				var before, after runtime.MemStats
				runtime.GC()
				runtime.ReadMemStats(&before)
				cpu := benchmarkCPUTime()
				start := time.Now()
				first := run(&probes[0])
				cold = time.Since(start)
				if cpu > 0 {
					coldCPU = benchmarkCPUTime() - cpu
				}
				b.Logf("%s first query: %v", mode, cold)
				runtime.ReadMemStats(&after)
				allocated = after.TotalAlloc - before.TotalAlloc
				runtime.GC()
				runtime.ReadMemStats(&after)
				retained = int64(after.HeapAlloc) - int64(before.HeapAlloc)
				for i := range probes {
					p := &probes[i]
					page := run(p)
					if i == 0 && page != first {
						b.Fatal("cold and warm ANN pages differ")
					}
					recalled += checkANNPage(b, page, p.want)
					// Subsequent warm requests must reproduce the observed page.
					p.want = page
				}
			} else {
				check(&probes[0])
			}
			b.ReportAllocs()
			i := 0
			cpu := benchmarkCPUTime()
			for b.Loop() {
				check(&probes[i%len(probes)])
				i++
			}
			reportRetrievalCPU(b, cpu)
			if rss := benchmarkPeakRSSBytes(); rss > 0 {
				b.ReportMetric(float64(rss)/(1<<20), "peak-MiB")
			}
			if approximate {
				b.ReportMetric(float64(retained)/(1<<20), "retained-MiB")
				if coldCPU > 0 {
					b.ReportMetric(float64(coldCPU)/1e6, "cpu-ms/first")
				}
				b.ReportMetric(float64(allocated), "B/first")
				b.ReportMetric(cold.Seconds()*1000, "ms/first")
				b.ReportMetric(float64(recalled)/float64(len(probes)*10), "recall@10")
			}
		})
	}
}

func checkANNPage(b *testing.B, page, want cosinePage) int {
	b.Helper()
	recalled := 0
	for j, hit := range page {
		if hit.id < 0 || hit.id >= 1_000_000 || math.IsNaN(hit.distance) || math.IsInf(hit.distance, 0) || j > 0 && hit.distance < page[j-1].distance {
			b.Fatalf("invalid ANN hit %v", hit)
		}
		for _, prior := range page[:j] {
			if prior.id == hit.id {
				b.Fatalf("duplicate ANN hit %v", hit)
			}
		}
		for _, exact := range want {
			if hit.id == exact.id {
				if hit.distance != exact.distance {
					b.Fatalf("wrong distance for ANN hit %d", hit.id)
				}
				recalled++
			}
		}
	}

	return recalled
}
