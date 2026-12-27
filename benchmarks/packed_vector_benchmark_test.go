package benchmarks

import (
	"database/sql"
	"encoding/binary"
	"math"
	"math/rand"
	"testing"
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
	for _, e := range []struct{ name, driver, dsn string }{
		{"tinySQL", "tinysql", "mem://?tenant=default"},
		{"SQLite-Go", "sqlite", ":memory:"},
	} {
		b.Run(e.name, func(b *testing.B) {
			db := openParity(b, e.driver, e.dsn)
			mustExec(b, db, "CREATE TABLE items (id INT, embedding BLOB)")
			rng := rand.New(rand.NewSource(769))
			var probes [4]cosineProbe
			for i := range probes {
				p := &probes[i]
				p.values, p.norm = packedSample(rng)
				p.input, p.want = vectorBlob(p.values[:]), emptyCosinePage()
			}
			loadRetrievalRows(b, db, "(?,?)", func(args []any, id int) []any {
				v, norm := packedSample(rng)
				for i := range probes {
					p := &probes[i]
					var dot float64
					for j, x := range v {
						dot += x * p.values[j]
					}
					p.want.offer(id, 1-dot/(norm*p.norm))
				}
				return append(args, id, vectorBlob(v[:]))
			})

			query := "SELECT id, _vec_distance FROM VEC_SEARCH('items','embedding',?,10,'cosine','flat') ORDER BY _vec_rank"
			if e.driver == "sqlite" {
				query = "SELECT id, embedding FROM items ORDER BY rowid"
			}
			stmt, err := db.Prepare(query)
			if err != nil {
				b.Fatal(err)
			}
			defer stmt.Close()
			run := func(p *cosineProbe) {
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
				if page != p.want {
					b.Fatalf("got %v, want %v", page, p.want)
				}
			}
			run(&probes[0])
			b.ReportAllocs()
			i := 0
			for b.Loop() {
				run(&probes[i%len(probes)])
				i++
			}
		})
	}
}
