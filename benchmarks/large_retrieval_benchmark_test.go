package benchmarks

import (
	"database/sql"
	"fmt"
	"math/rand"
	"slices"
	"strings"
	"testing"
	"time"
)

// Use the same prepared batches and one transaction for both engines.
// Report query costs separately from loading and building the indexes.
func loadRetrievalRows(b *testing.B, db *sql.DB, tuple string, fill func([]any, int) []any) {
	b.Helper()
	const batch = 100
	tx, err := db.Begin()
	if err != nil {
		b.Fatal(err)
	}
	defer tx.Rollback()
	stmt, err := tx.Prepare("INSERT INTO items VALUES " + strings.TrimSuffix(strings.Repeat(tuple+",", batch), ","))
	if err != nil {
		b.Fatal(err)
	}
	defer stmt.Close()
	var args []any
	for start := 0; start < 1_000_000; start += batch {
		args = args[:0]
		for i := range batch {
			args = fill(args, start+i)
		}
		if _, err := stmt.Exec(args...); err != nil {
			b.Fatal(err)
		}
	}
	if err := tx.Commit(); err != nil {
		b.Fatal(err)
	}
}

type retrievalQuery struct {
	args []any
	want []int
}

func reportRetrievalCPU(b *testing.B, start int64) {
	if end := benchmarkCPUTime(); start > 0 && end > start && b.N > 0 {
		b.ReportMetric(float64(end-start)/float64(b.N), "cpu-ns/op")
	}
}

func measureRetrieval(b *testing.B, db *sql.DB, query string, probes []retrievalQuery) {
	b.Helper()
	stmt, err := db.Prepare(query)
	if err != nil {
		b.Fatal(err)
	}
	defer stmt.Close()
	read := func(p retrievalQuery) {
		rows, err := stmt.Query(p.args...)
		if err != nil {
			b.Fatal(err)
		}
		defer rows.Close()
		n := 0
		var id int
		for rows.Next() {
			if err := rows.Scan(&id); err != nil {
				b.Fatal(err)
			}
			if n >= len(p.want) || id != p.want[n] {
				b.Fatalf("probe %v: unexpected ID %d at position %d, want %v", p.args, id, n, p.want)
			}
			n++
		}
		if err := rows.Err(); err != nil || n != len(p.want) {
			b.Fatalf("probe %v: got %d rows, want %d, err=%v", p.args, n, len(p.want), err)
		}
	}
	read(probes[0]) // Includes any lazy index construction.
	b.ReportAllocs()
	i := 0
	cpu := benchmarkCPUTime()
	for b.Loop() {
		read(probes[i%len(probes)])
		i++
	}
	reportRetrievalCPU(b, cpu)
}

func BenchmarkMillionViewport(b *testing.B) {
	benchmarkMillionViewport(b, false, false)
}

// Keep the same number of hits but move each point independently within
// its cell. Both axes now have high cardinality, as in raw GPS observations.
func BenchmarkMillionScatteredViewport(b *testing.B) {
	benchmarkMillionViewport(b, true, false)
}

// Include a new coordinate in the first probe after both indexes exist.
func BenchmarkMillionAppendedViewport(b *testing.B) {
	benchmarkMillionViewport(b, true, true)
}

func benchmarkMillionViewport(b *testing.B, scatter, appendPoint bool) {
	// Random insertion order, 1000 x 1000 points, 64 matches per box.
	ids := rand.New(rand.NewSource(42)).Perm(1_000_000)
	cells := make([]int, len(ids))
	for cell, id := range ids {
		cells[id] = cell
	}
	lat := func(y int) float64 { return 48 + float64(y)/1000 }
	lon := func(x int) float64 { return 11 + float64(x)/1000 }
	probes := make([]retrievalQuery, 64)
	for i := range probes {
		x, y := i*151%990, i*73%990
		p := &probes[i]
		p.args = []any{lat(y), lat(y + 7), lon(x), lon(x + 7)}
		if scatter {
			p.args = []any{lat(y), lat(y + 8), lon(x), lon(x + 8)}
		}
		for j := y; j < y+8; j++ {
			p.want = append(p.want, ids[j*1000+x:j*1000+x+8]...)
		}
		if appendPoint && i == 0 {
			p.want = append(p.want, len(ids))
		}
		slices.Sort(p.want)
	}
	for _, eng := range []struct{ name, driver, dsn string }{
		{"tinySQL", "tinysql", "mem://?tenant=default"},
		{"SQLite", "sqlite", ":memory:"},
		{"SQLite-RTree", "sqlite", ":memory:"},
	} {
		b.Run(eng.name, func(b *testing.B) {
			db := openParity(b, eng.driver, eng.dsn)
			mustExec(b, db, "CREATE TABLE items (id INT, lat REAL, lon REAL)")
			rng := rand.New(rand.NewSource(97))
			loadRetrievalRows(b, db, "(?,?,?)", func(args []any, id int) []any {
				cell := cells[id]
				y, x := lat(cell/1000), lon(cell%1000)
				if scatter {
					y += rng.Float64() / 1000
					x += rng.Float64() / 1000
				}
				return append(args, id, y, x)
			})
			query := "SELECT id FROM items WHERE lat BETWEEN ? AND ? AND lon BETWEEN ? AND ? ORDER BY id"
			cpu := benchmarkCPUTime()
			start := time.Now()
			if eng.name == "SQLite-RTree" {
				// SQLite R*Tree rounds its bounds outwards. Check the original
				// double-precision coordinates before projecting each hit.
				mustExec(b, db, "CREATE VIRTUAL TABLE boxes USING rtree(item, south, north, west, east)")
				mustExec(b, db, "INSERT INTO boxes SELECT rowid, lat, lat, lon, lon FROM items")
				query = `SELECT id FROM boxes JOIN items ON items.rowid = boxes.item
					WHERE north >= ?1 AND south <= ?2 AND east >= ?3 AND west <= ?4
					  AND lat BETWEEN ?1 AND ?2 AND lon BETWEEN ?3 AND ?4 ORDER BY id`
			} else {
				mustExec(b, db, "CREATE INDEX coords ON items(lat, lon)")
			}
			build := time.Since(start)
			buildCPU := benchmarkCPUTime() - cpu
			if appendPoint {
				mustExec(b, db, "INSERT INTO items VALUES (1000000, 48.0005, 11.0005)")
				if eng.name == "SQLite-RTree" {
					mustExec(b, db, "INSERT INTO boxes SELECT rowid, lat, lat, lon, lon FROM items WHERE rowid = 1000001")
				}
			}
			measureRetrieval(b, db, query, probes)
			b.ReportMetric(build.Seconds()*1000, "ms/build")
			if cpu > 0 && buildCPU > 0 {
				b.ReportMetric(float64(buildCPU)/1e6, "cpu-ms/build")
			}
		})
	}
}

func BenchmarkMillionPhrase(b *testing.B) {
	// Equal token counts and term frequencies give equal BM25 scores.
	// SQLite rowid and tinySQL physical order both follow insertion order.
	probes := make([]retrievalQuery, 64)
	texts := make([]string, 1000)
	for i := range texts {
		texts[i] = fmt.Sprintf("follow the trail marker%d toward the river and return via the bridge", i)
	}
	for i := range probes {
		marker := i * 73 % len(texts)
		probes[i].args = []any{fmt.Sprintf(`"trail marker%d"`, marker)}
		for j := range 10 {
			probes[i].want = append(probes[i].want, j*len(texts)+marker)
		}
	}
	benchmarkMillionFTS(b, texts, probes)
}

// Each term occurs in 125,000 documents. The shortest documents contain
// two occurrences, so their BM25 scores tie above all longer matches.
// Distribute those winners across the corpus instead of front-loading them.
func BenchmarkMillionTerm(b *testing.B) {
	benchmarkFrequentTerms(b, false)
}

// The two disjoint terms have identical corpus statistics. Winners
// alternate between their posting lists in physical row order.
func BenchmarkMillionDisjunction(b *testing.B) {
	benchmarkFrequentTerms(b, true)
}

func benchmarkFrequentTerms(b *testing.B, disjunction bool) {
	terms := []string{"bridge", "forest", "trail", "station", "lake", "museum", "park", "summit"}
	probes := make([]retrievalQuery, len(terms))
	texts := make([]string, 4093*len(terms))
	for i, term := range terms {
		probes[i].args = []any{term}
		for j := range 10 {
			probes[i].want = append(probes[i].want, j*len(texts)+i)
		}
		for j := i; j < len(texts); j += len(terms) {
			switch {
			case j == i:
				texts[j] = term + " " + term
			case j%29 == 0:
				texts[j] = term + " access and directions to the " + term
			case j%3 == 0:
				texts[j] = "route to the " + term
			default:
				texts[j] = "follow the signs to the nearest " + term
			}
		}
	}
	if disjunction {
		probes = probes[:len(terms)/2]
		for i := range probes {
			probes[i] = retrievalQuery{args: []any{terms[i] + " OR " + terms[i+len(probes)]}}
			for j := range 10 {
				probes[i].want = append(probes[i].want, j/2*len(texts)+i+j%2*len(probes))
			}
		}
	}
	benchmarkMillionFTS(b, texts, probes)
}

func benchmarkMillionFTS(b *testing.B, texts []string, probes []retrievalQuery) {
	for _, e := range []struct{ name, driver, dsn, ddl, query string }{
		{"tinySQL", "tinysql", "mem://?tenant=default", "CREATE TABLE items (id INT, body TEXT)",
			"SELECT id FROM FTS5_SEARCH('items', ?, 10, 'body') ORDER BY _fts_rank"},
		{"SQLite", "sqlite", ":memory:", "CREATE VIRTUAL TABLE items USING fts5(id UNINDEXED, body)",
			"SELECT id FROM items WHERE items MATCH ? ORDER BY rank, rowid LIMIT 10"},
	} {
		b.Run(e.name, func(b *testing.B) {
			db := openParity(b, e.driver, e.dsn)
			mustExec(b, db, e.ddl)
			loadRetrievalRows(b, db, "(?,?)", func(args []any, id int) []any {
				return append(args, id, texts[id%len(texts)])
			})
			if e.driver == "sqlite" {
				mustExec(b, db, "INSERT INTO items(items) VALUES('optimize')")
			}
			measureRetrieval(b, db, e.query, probes)
		})
	}
}
