package benchmarks

import (
	"cmp"
	"container/heap"
	"database/sql"
	"encoding/binary"
	"fmt"
	"math"
	"math/rand"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/SimonWaldherr/tinySQL/internal/engine/search"
	"github.com/SimonWaldherr/tinySQL/internal/sqlitetest"
	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

const (
	rssRows = 1_000_000
	rssK    = 8192
)

func rssDir(t testing.TB) string {
	t.Helper()
	dir := os.Getenv("TINYSQL_RSS_DIR")
	if dir == "" {
		t.Skip("set TINYSQL_RSS_DIR to a fresh fixture path")
	}
	return dir
}

func checkRSS(t testing.TB, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func rssProbe() ([packedDimensions]float64, float64) {
	return packedSample(rand.New(rand.NewSource(769)))
}

// Build both artifacts outside the measured process. Refuse to reuse a
// directory since a partial build could otherwise leave stale tables.
func TestPreparePagedRSS(t *testing.T) {
	sqlitetest.Require(t)
	dir := rssDir(t)
	checkRSS(t, os.Mkdir(dir, 0700))
	builder, err := storage.OpenPagedArtifactBuilder(filepath.Join(dir, "paged"), 8<<20, 0)
	checkRSS(t, err)
	defer builder.Close()
	db, err := sql.Open("sqlite", filepath.Join(dir, "reference.db"))
	checkRSS(t, err)
	defer db.Close()
	db.SetMaxOpenConns(1)
	_, err = db.Exec(`PRAGMA page_size=8192;
 CREATE VIRTUAL TABLE boxes USING rtree_i32(id,minx,maxx,miny,maxy);
 CREATE TABLE chunks(id INTEGER PRIMARY KEY,embedding BLOB,body BLOB)`)
	checkRSS(t, err)
	load := func(table *storage.Table, insert string, row func(int) []any) {
		t.Helper()
		checkRSS(t, builder.Backend().SaveTable("default", table))
		tx, err := db.Begin()
		checkRSS(t, err)
		defer tx.Rollback()
		stmt, err := tx.Prepare(insert)
		checkRSS(t, err)
		defer stmt.Close()
		batch := make([][]any, 0, 1000)
		for i := range rssRows {
			values := row(i)
			if _, err := stmt.Exec(values...); err != nil {
				t.Fatal(err)
			}
			batch = append(batch, values)
			if len(batch) == cap(batch) || i == rssRows-1 {
				if ok, err := builder.AppendRowsFast("default", table.Name, batch); !ok || err != nil {
					t.Fatalf("append %s: %v %v", table.Name, ok, err)
				}
				batch = batch[:0]
			}
		}
		checkRSS(t, tx.Commit())
	}
	points := storage.NewTable("points", []storage.Column{
		{Name: "id", Type: storage.IntType},
		{Name: "x", Type: storage.IntType},
		{Name: "y", Type: storage.IntType},
	}, false)
	checkRSS(t, points.CreateSecondaryIndex("coords", []string{"x", "y"}, true))
	checkRSS(t, points.CreateSecondaryIndex("by_id", []string{"id"}, true))
	load(points, "INSERT INTO boxes VALUES(?1,?2,?2,?3,?3)", func(i int) []any { return []any{int64(i), int64(i / 1000), int64(i % 1000)} })
	t.Log("points loaded")
	chunks := storage.NewTable("chunks", []storage.Column{
		{Name: "id", Type: storage.IntType},
		{Name: "embedding", Type: storage.BlobType},
		{Name: "body", Type: storage.BlobType},
	}, false)
	rng := rand.New(rand.NewSource(912))
	body := make([]byte, 1024)
	q, norm := rssProbe()
	all := make([]rssHit, rssRows)
	load(chunks, "INSERT INTO chunks VALUES(?,?,?)", func(i int) []any {
		v, vn := packedSample(rng)
		var dot float64
		for j, x := range v {
			dot += x * q[j]
		}
		all[i] = rssHit{int64(i), 1 - dot/(vn*norm)}
		return []any{int64(i), vectorBlob(v[:]), body}
	})
	checkRSS(t, builder.Close())
	slices.SortFunc(all, compareRSSHits)
	f, err := os.Create(filepath.Join(dir, "expected.bin"))
	checkRSS(t, err)
	defer f.Close()
	checkRSS(t, binary.Write(f, binary.LittleEndian, all[:rssK]))
}

type rssHit struct {
	ID       int64
	Distance float64
}

func compareRSSHits(a, b rssHit) int {
	if c := cmp.Compare(a.Distance, b.Distance); c != 0 {
		return c
	}
	return cmp.Compare(a.ID, b.ID)
}

// SQLite supplies the packed column to the same Go distance kernel.
type rssHeap []rssHit

func (h rssHeap) Len() int           { return len(h) }
func (h rssHeap) Less(i, j int) bool { return compareRSSHits(h[i], h[j]) > 0 }
func (h rssHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *rssHeap) Push(x any)        { *h = append(*h, x.(rssHit)) }
func (h *rssHeap) Pop() any {
	n := len(*h) - 1
	x := (*h)[n]
	*h = (*h)[:n]
	return x
}

// Run exactly one sub-benchmark per process. RSS is a lifetime high water mark.
func BenchmarkPagedRSS(b *testing.B) {
	dir := rssDir(b)
	for _, work := range []string{"gis-256", "gis-250k", "rag-10", "rag-8192"} {
		for _, driver := range []string{"tinysql", "sqlite"} {
			b.Run(work+"/"+driver, func(b *testing.B) {
				sqlite := driver == "sqlite"
				dsn := "file:" + filepath.Join(dir, "paged") + "?mode=paged_index&read_only=1&max_memory_bytes=4MiB&io_profile=default"
				if sqlite {
					dsn = "file:" + filepath.Join(dir, "reference.db") + "?mode=ro&immutable=1"
				}
				db := openParity(b, driver, dsn)
				if sqlite {
					configureSQLiteRead(b, db)
				}
				var run func()
				switch work {
				case "gis-256":
					run = rssGIS(b, db, sqlite, 16)
				case "gis-250k":
					run = rssGIS(b, db, sqlite, 500)
				case "rag-10":
					run = rssRAG(b, db, sqlite, dir, 10)
				case "rag-8192":
					run = rssRAG(b, db, sqlite, dir, rssK)
				}
				b.ReportAllocs()
				for b.Loop() {
					run()
				}
				if peak := benchmarkPeakRSSBytes(); peak > 0 {
					b.ReportMetric(float64(peak)/(1<<20), "peak-MiB")
				}
			})
		}
	}
}

func rssGIS(b *testing.B, db *sql.DB, sqlite bool, side int) func() {
	query := "SELECT id FROM points WHERE x BETWEEN ? AND ? AND y BETWEEN ? AND ? ORDER BY id"
	if sqlite {
		query = "SELECT id FROM boxes WHERE maxx>=? AND minx<=? AND maxy>=? AND miny<=? ORDER BY id"
	}
	stmt, err := db.Prepare(query)
	checkRSS(b, err)
	b.Cleanup(func() { stmt.Close() })
	return func() {
		rows, err := stmt.Query(200, 199+side, 250, 249+side)
		checkRSS(b, err)
		defer rows.Close()
		var id int64
		n := 0
		for rows.Next() {
			if err := rows.Scan(&id); err != nil {
				b.Fatal(err)
			}
			if id != int64((200+n/side)*1000+250+n%side) {
				b.Fatalf("row %d: id %d", n, id)
			}
			n++
		}
		checkRSS(b, rows.Err())
		if n != side*side {
			b.Fatalf("got %d points", n)
		}
	}
}

func rssRAG(b *testing.B, db *sql.DB, sqlite bool, dir string, k int) func() {
	q, norm := rssProbe()
	query := fmt.Sprintf("SELECT id,_vec_distance FROM VEC_SEARCH('chunks','embedding',?,%d,'cosine','flat') ORDER BY _vec_rank", k)
	args := []any{vectorBlob(q[:])}
	if sqlite {
		query = "SELECT id,embedding FROM chunks ORDER BY rowid"
		args = nil
	}
	stmt, err := db.Prepare(query)
	checkRSS(b, err)
	b.Cleanup(func() { stmt.Close() })
	expected := make([]rssHit, k)
	f, err := os.Open(filepath.Join(dir, "expected.bin"))
	checkRSS(b, err)
	defer f.Close()
	checkRSS(b, binary.Read(f, binary.LittleEndian, expected))
	return func() {
		rows, err := stmt.Query(args...)
		checkRSS(b, err)
		defer rows.Close()
		got := make(rssHeap, 0, k)
		var scratch []float64
		var hit rssHit
		var raw sql.RawBytes
		for rows.Next() {
			if !sqlite {
				if err := rows.Scan(&hit.ID, &hit.Distance); err != nil {
					b.Fatal(err)
				}
				got = append(got, hit)
				continue
			}
			if err := rows.Scan(&hit.ID, &raw); err != nil {
				b.Fatal(err)
			}
			d, ok := search.PackedCosineDistance(raw, q[:], norm, &scratch)
			if !ok {
				b.Fatal("bad vector")
			}
			hit.Distance = d
			if len(got) < k {
				heap.Push(&got, hit)
			} else if compareRSSHits(hit, got[0]) < 0 {
				got[0] = hit
				heap.Fix(&got, 0)
			}
		}
		checkRSS(b, rows.Err())
		if sqlite {
			slices.SortFunc(got, compareRSSHits)
		}
		if len(got) != k {
			b.Fatalf("got %d hits", len(got))
		}
		for i, h := range got {
			if h.ID != expected[i].ID || !(math.Abs(h.Distance-expected[i].Distance) < 1e-12) {
				b.Fatalf("hit %d: got %v, want %v", i, h, expected[i])
			}
		}
	}
}
