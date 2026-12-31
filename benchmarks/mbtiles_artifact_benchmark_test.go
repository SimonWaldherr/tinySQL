//go:build sqliteimport && !js && !wasm && !baremetal

package benchmarks

import (
	"bytes"
	"context"
	"database/sql"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/SimonWaldherr/tinySQL/internal/sqlitetest"
	"github.com/SimonWaldherr/tinySQL/internal/tileartifact"
)

// BenchmarkMBTilesArtifactAgainstSQLite measures production artifact import
// and a transactional SQLite copy of the same flat MBTiles data. ns/op measures
// import; open_point_us measures an immediate reopen and first point read in
// the importing process, including any validation the production APIs perform. Access p50/p95/p99
// and parallel reader measurements live in BenchmarkPagedIndexMBTilesAccess.
func BenchmarkMBTilesArtifactAgainstSQLite(b *testing.B) {
	benchmarkMBTilesArtifactAgainstSQLite(b, 4_096, false)
}

func BenchmarkMBTilesArtifactAgainstSQLite32K(b *testing.B) {
	benchmarkMBTilesArtifactAgainstSQLite(b, 32_768, false)
}

func BenchmarkMBTilesArtifactWithXYIndexAgainstSQLite(b *testing.B) {
	benchmarkMBTilesArtifactAgainstSQLite(b, 4_096, true)
}

// BenchmarkMBTilesNormalizedSourceImport measures fully validated imports of
// shared image payloads with and without a coordinate index on the source map.
func BenchmarkMBTilesNormalizedSourceImport(b *testing.B) {
	b.Run("unindexed-map", func(b *testing.B) { benchmarkMBTilesNormalizedSourceImport(b, false) })
	b.Run("indexed-map", func(b *testing.B) { benchmarkMBTilesNormalizedSourceImport(b, true) })
}

func benchmarkMBTilesNormalizedSourceImport(b *testing.B, indexedMap bool) {
	sqlitetest.Require(b)
	source := filepath.Join(b.TempDir(), "normalized.mbtiles")
	src, err := sql.Open("sqlite", source)
	if err != nil {
		b.Fatal(err)
	}
	_, seedErr := src.Exec(`
		CREATE TABLE map(zoom_level INTEGER,tile_column INTEGER,tile_row INTEGER,tile_id TEXT);
		CREATE TABLE images(tile_id TEXT PRIMARY KEY,tile_data BLOB);
		WITH RECURSIVE seq(i) AS (SELECT 0 UNION ALL SELECT i+1 FROM seq WHERE i<1023)
		INSERT INTO images SELECT printf('%04d',i),CAST(printf('%04d',i)||zeroblob(CASE WHEN i%5=0 THEN 9000 ELSE 900 END) AS BLOB) FROM seq;
		WITH RECURSIVE seq(i) AS (SELECT 8191 UNION ALL SELECT i-1 FROM seq WHERE i>0)
		INSERT INTO map SELECT 8,i%256,i/256,printf('%04d',i%1024) FROM seq;`)
	if seedErr == nil && indexedMap {
		_, seedErr = src.Exec("CREATE UNIQUE INDEX map_zxy ON map(zoom_level,tile_column,tile_row)")
	}
	if closeErr := src.Close(); seedErr != nil || closeErr != nil {
		b.Fatalf("seed normalized source: %v, close: %v", seedErr, closeErr)
	}

	want := append([]byte("0775"), make([]byte, 9000)...)
	for _, schema := range []tileartifact.MBTilesArtifactSchema{tileartifact.MBTilesSchemaFlat, tileartifact.MBTilesSchemaNormalized} {
		b.Run(string(schema), func(b *testing.B) {
			target := filepath.Join(b.TempDir(), "dataset.tinysql")
			opts := tileartifact.MBTilesArtifactOptions{Schema: schema, BatchSize: 512, MaxMemoryBytes: 64 << 20}
			b.ReportAllocs()
			for b.Loop() {
				result, err := tileartifact.ImportMBTilesArtifact(b.Context(), source, target, &opts)
				b.StopTimer()
				if err != nil {
					b.Fatal(err)
				}
				if result.Estimate.TileCount != 8192 {
					b.Fatalf("unexpected estimate: %+v", result.Estimate)
				}
				reader, err := tileartifact.OpenMBTilesReader(b.Context(), target, 16<<20)
				if err != nil {
					b.Fatal(err)
				}
				data, found, lookupErr := reader.LookupTile(b.Context(), 8, 7, 7)
				if closeErr := reader.Close(); lookupErr != nil || closeErr != nil || !found || !bytes.Equal(data, want) {
					b.Fatalf("normalized parity lookup: found=%v bytes=%d error=%v close=%v", found, len(data), lookupErr, closeErr)
				}
				if err := os.RemoveAll(target); err != nil {
					b.Fatal(err)
				}
				b.StartTimer()
			}
			if peak := benchmarkPeakRSSBytes(); peak > 0 {
				b.ReportMetric(float64(peak), "peak_rss_B")
			}
		})
	}
}

func benchmarkMBTilesArtifactAgainstSQLite(b *testing.B, tileCount int, addXYIndex bool) {
	sqlitetest.Require(b)
	source := filepath.Join(b.TempDir(), "source.mbtiles")
	buildValidArtifactBenchmarkSource(b, source, tileCount)
	if addXYIndex {
		db, err := sql.Open("sqlite", source)
		if err != nil {
			b.Fatal(err)
		}
		_, execErr := db.Exec("CREATE INDEX tiles_xy ON tiles(tile_column,tile_row)")
		closeErr := db.Close()
		if execErr != nil || closeErr != nil {
			b.Fatalf("add source XY index: %v, close: %v", execErr, closeErr)
		}
	}
	ctx := context.Background()
	wantTile := mbtilesBenchmarkPayload(7*256 + 7)

	b.Run("tinySQL/dataset.tinysql", func(b *testing.B) {
		dir := b.TempDir()
		var totalBytes int64
		var openPointTime time.Duration
		for i := 0; b.Loop(); i++ {
			target := filepath.Join(dir, fmt.Sprintf("tinysql-%d.tinysql", i))
			_, err := tileartifact.ImportMBTilesArtifact(ctx, source, target, &tileartifact.MBTilesArtifactOptions{Schema: tileartifact.MBTilesSchemaFlat, BatchSize: 512, MaxMemoryBytes: 64 << 20})
			b.StopTimer()
			if err != nil {
				b.Fatal(err)
			}
			totalBytes += directoryBytes(b, target)
			openStart := time.Now()
			reader, err := tileartifact.OpenMBTilesReader(ctx, target, 16<<20)
			if err != nil {
				b.Fatal(err)
			}
			data, found, err := reader.LookupTile(ctx, 8, 7, 7)
			openPointTime += time.Since(openStart)
			if err != nil || !found || !bytes.Equal(data, wantTile) {
				b.Fatalf("point parity lookup: found=%v bytes=%d err=%v", found, len(data), err)
			}
			if err := reader.Close(); err != nil {
				b.Fatal(err)
			}
			if err := os.RemoveAll(target); err != nil {
				b.Fatal(err)
			}
			b.StartTimer()
		}
		b.ReportMetric(float64(totalBytes)/float64(b.N), "artifact_B")
		b.ReportMetric(float64(openPointTime.Nanoseconds())/float64(b.N)/1000, "open_point_us")
		if peak := benchmarkPeakRSSBytes(); peak > 0 {
			b.ReportMetric(float64(peak), "peak_rss_B")
		}
	})

	b.Run("SQLite/mbtiles-copy", func(b *testing.B) {
		dir := b.TempDir()
		var totalBytes int64
		var openPointTime time.Duration
		for i := 0; b.Loop(); i++ {
			target := filepath.Join(dir, fmt.Sprintf("sqlite-%d.mbtiles", i))
			copyFlatSQLiteBenchmark(b, source, target)
			b.StopTimer()
			totalBytes += directoryBytes(b, target)
			openStart := time.Now()
			reader, err := sql.Open("sqlite", "file:"+target+"?mode=ro&immutable=1")
			if err != nil {
				b.Fatal(err)
			}
			var data []byte
			err = reader.QueryRowContext(ctx, `SELECT tile_data FROM tiles WHERE zoom_level=? AND tile_column=? AND tile_row=?`, 8, 7, 7).Scan(&data)
			openPointTime += time.Since(openStart)
			if err != nil || !bytes.Equal(data, wantTile) {
				b.Fatalf("point parity lookup: bytes=%d err=%v", len(data), err)
			}
			if err := reader.Close(); err != nil {
				b.Fatal(err)
			}
			if err := os.Remove(target); err != nil {
				b.Fatal(err)
			}
			b.StartTimer()
		}
		b.ReportMetric(float64(totalBytes)/float64(b.N), "database_B")
		b.ReportMetric(float64(openPointTime.Nanoseconds())/float64(b.N)/1000, "open_point_us")
		if peak := benchmarkPeakRSSBytes(); peak > 0 {
			b.ReportMetric(float64(peak), "peak_rss_B")
		}
	})
}

// BenchmarkMBTilesArtifactDesktopFixtureAccess runs the serving comparison on
// an explicitly supplied real fixture (for example full DACH). It is opt-in:
// the artifact must already have passed the importer tests, so the benchmark
// never creates or mutates a multi-gigabyte dataset.
//
// TINySQL_MBtiles_SOURCE=/private/tmp/dach-optimized.mbtiles \
// TINySQL_MBtiles_ARTIFACT=/private/tmp/dach.dataset.tinysql \
//
//	scripts/with-sqlite.sh go test -tags=sqliteimport,sqlitecompare ./benchmarks -run '^$' \
//	  -bench '^BenchmarkMBTilesArtifactDesktopFixtureAccess$' -benchmem -count=5
func BenchmarkMBTilesArtifactDesktopFixtureAccess(b *testing.B) {
	sqlitetest.Require(b)
	source := os.Getenv("TINySQL_MBtiles_SOURCE")
	artifact := os.Getenv("TINySQL_MBtiles_ARTIFACT")
	if source == "" || artifact == "" {
		b.Skip("set TINySQL_MBtiles_SOURCE and TINySQL_MBtiles_ARTIFACT to benchmark an external MBTiles fixture")
	}
	if _, err := os.Stat(artifact); err != nil {
		b.Skipf("artifact is unavailable: %v", err)
	}
	src, err := sql.Open("sqlite", "file:"+source+"?mode=ro&immutable=1")
	if err != nil {
		b.Fatal(err)
	}
	defer src.Close()
	corpus := desktopFixtureBenchmarkCorpus(b, src, 1024)
	rng := rand.New(rand.NewSource(0xDA4C))
	rng.Shuffle(len(corpus), func(i, j int) { corpus[i], corpus[j] = corpus[j], corpus[i] })

	b.Run("tinySQL/point/warm", func(b *testing.B) {
		reader, err := tileartifact.OpenMBTilesReader(context.Background(), artifact, 64<<20)
		if err != nil {
			b.Fatal(err)
		}
		defer reader.Close()
		for _, request := range corpus {
			lookupDesktopFixtureArtifactPoint(b, reader, request)
		}
		benchmarkLatencyCorpus(b, directoryBytes(b, artifact), func(i int) {
			lookupDesktopFixtureArtifactPoint(b, reader, corpus[i%len(corpus)])
		})
	})

	b.Run("SQLite/point/warm", func(b *testing.B) {
		stmt, err := src.Prepare(`SELECT tile_data FROM tiles WHERE zoom_level=? AND tile_column=? AND tile_row=?`)
		if err != nil {
			b.Fatal(err)
		}
		defer stmt.Close()
		for _, request := range corpus {
			lookupDesktopFixtureSQLitePoint(b, stmt, request)
		}
		benchmarkLatencyCorpus(b, artifactSize(b, source), func(i int) {
			lookupDesktopFixtureSQLitePoint(b, stmt, corpus[i%len(corpus)])
		})
	})

	b.Run("tinySQL/spatial/warm", func(b *testing.B) {
		reader, err := tileartifact.OpenMBTilesReader(context.Background(), artifact, 64<<20)
		if err != nil {
			b.Fatal(err)
		}
		defer reader.Close()
		benchmarkLatencyCorpus(b, directoryBytes(b, artifact), func(i int) {
			lookupDesktopFixtureArtifactRange(b, reader, corpus[i%len(corpus)])
		})
	})

	b.Run("SQLite/spatial/warm", func(b *testing.B) {
		stmt, err := src.Prepare(`SELECT zoom_level,tile_column,tile_row,tile_data FROM tiles WHERE zoom_level=? AND tile_column BETWEEN ? AND ? AND tile_row BETWEEN ? AND ?`)
		if err != nil {
			b.Fatal(err)
		}
		defer stmt.Close()
		benchmarkLatencyCorpus(b, artifactSize(b, source), func(i int) {
			lookupDesktopFixtureSQLiteRange(b, stmt, corpus[i%len(corpus)])
		})
	})
}

type desktopFixtureBenchmarkTile struct {
	z, x, y int
	data    []byte
}

func desktopFixtureBenchmarkCorpus(b *testing.B, db *sql.DB, limit int) []desktopFixtureBenchmarkTile {
	b.Helper()
	levelRows, err := db.Query(`SELECT DISTINCT zoom_level FROM tiles ORDER BY zoom_level`)
	if err != nil {
		b.Fatal(err)
	}
	var levels []int
	for levelRows.Next() {
		var z int
		if err := levelRows.Scan(&z); err != nil {
			_ = levelRows.Close()
			b.Fatal(err)
		}
		levels = append(levels, z)
	}
	if err := levelRows.Err(); err != nil {
		_ = levelRows.Close()
		b.Fatal(err)
	}
	if err := levelRows.Close(); err != nil {
		b.Fatal(err)
	}
	if len(levels) == 0 {
		b.Fatal("MBTiles fixture has no tile zoom levels")
	}
	perLevel := (limit + len(levels) - 1) / len(levels)
	corpus := make([]desktopFixtureBenchmarkTile, 0, perLevel*len(levels))
	for _, z := range levels {
		rows, err := db.Query(`SELECT zoom_level,tile_column,tile_row,tile_data FROM tiles WHERE zoom_level=? ORDER BY tile_column,tile_row LIMIT ?`, z, perLevel)
		if err != nil {
			b.Fatal(err)
		}
		for rows.Next() {
			var request desktopFixtureBenchmarkTile
			if err := rows.Scan(&request.z, &request.x, &request.y, &request.data); err != nil {
				_ = rows.Close()
				b.Fatal(err)
			}
			corpus = append(corpus, request)
		}
		if err := rows.Err(); err != nil {
			_ = rows.Close()
			b.Fatal(err)
		}
		if err := rows.Close(); err != nil {
			b.Fatal(err)
		}
	}
	if len(corpus) == 0 {
		b.Fatal("MBTiles fixture has no tiles")
	}
	return corpus
}

func lookupDesktopFixtureArtifactPoint(b *testing.B, reader *tileartifact.MBTilesReader, want desktopFixtureBenchmarkTile) {
	b.Helper()
	got, found, err := reader.LookupTile(context.Background(), want.z, want.x, want.y)
	if err != nil || !found || !bytes.Equal(got, want.data) {
		b.Fatalf("tinySQL point z/x/y=%d/%d/%d found=%v err=%v", want.z, want.x, want.y, found, err)
	}
}

func lookupDesktopFixtureSQLitePoint(b *testing.B, stmt *sql.Stmt, want desktopFixtureBenchmarkTile) {
	b.Helper()
	var got []byte
	if err := stmt.QueryRow(want.z, want.x, want.y).Scan(&got); err != nil || !bytes.Equal(got, want.data) {
		b.Fatalf("SQLite point z/x/y=%d/%d/%d err=%v", want.z, want.x, want.y, err)
	}
}

func lookupDesktopFixtureArtifactRange(b *testing.B, reader *tileartifact.MBTilesReader, want desktopFixtureBenchmarkTile) {
	b.Helper()
	xMax, yMax := desktopFixtureBenchmarkRange(want)
	matched := false
	err := reader.ScanTileRange(context.Background(), want.z, want.x, xMax, want.y, yMax, func(z, x, y int, data []byte) bool {
		if z == want.z && x == want.x && y == want.y && bytes.Equal(data, want.data) {
			matched = true
		}
		return true
	})
	if err != nil || !matched {
		b.Fatalf("tinySQL spatial z/x/y=%d/%d/%d matched=%v err=%v", want.z, want.x, want.y, matched, err)
	}
}

func lookupDesktopFixtureSQLiteRange(b *testing.B, stmt *sql.Stmt, want desktopFixtureBenchmarkTile) {
	b.Helper()
	xMax, yMax := desktopFixtureBenchmarkRange(want)
	rows, err := stmt.Query(want.z, want.x, xMax, want.y, yMax)
	if err != nil {
		b.Fatal(err)
	}
	defer rows.Close()
	matched := false
	for rows.Next() {
		var z, x, y int
		var data []byte
		if err := rows.Scan(&z, &x, &y, &data); err != nil {
			b.Fatal(err)
		}
		if z == want.z && x == want.x && y == want.y && bytes.Equal(data, want.data) {
			matched = true
		}
	}
	if err := rows.Err(); err != nil || !matched {
		b.Fatalf("SQLite spatial z/x/y=%d/%d/%d matched=%v err=%v", want.z, want.x, want.y, matched, err)
	}
}

func desktopFixtureBenchmarkRange(tile desktopFixtureBenchmarkTile) (xMax, yMax int) {
	limit := 1 << tile.z
	xMax, yMax = tile.x+1, tile.y+1
	if xMax >= limit {
		xMax = limit - 1
	}
	if yMax >= limit {
		yMax = limit - 1
	}
	return xMax, yMax
}

func buildValidArtifactBenchmarkSource(tb testing.TB, path string, n int) {
	tb.Helper()
	db, err := sql.Open("sqlite", path)
	if err != nil {
		tb.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec(`CREATE TABLE metadata(name TEXT,value TEXT); CREATE TABLE tiles(zoom_level INTEGER,tile_column INTEGER,tile_row INTEGER,tile_data BLOB); INSERT INTO metadata VALUES('name','benchmark');`); err != nil {
		tb.Fatal(err)
	}
	tx, err := db.Begin()
	if err != nil {
		tb.Fatal(err)
	}
	defer tx.Rollback()
	stmt, err := tx.Prepare(`INSERT INTO tiles VALUES(?,?,?,?)`)
	if err != nil {
		tb.Fatal(err)
	}
	defer stmt.Close()
	for i := 0; i < n; i++ {
		z := 8
		x, y := i%256, i/256
		if _, err := stmt.Exec(z, x, y, mbtilesBenchmarkPayload(i)); err != nil {
			tb.Fatal(err)
		}
	}
	if err := tx.Commit(); err != nil {
		tb.Fatal(err)
	}
}

func copyFlatSQLiteBenchmark(tb testing.TB, source, target string) {
	tb.Helper()
	dst, err := sql.Open("sqlite", target)
	if err != nil {
		tb.Fatal(err)
	}
	dst.SetMaxOpenConns(1)
	defer dst.Close()
	if _, err := dst.Exec(`ATTACH DATABASE ? AS source`, "file:"+source+"?mode=ro&immutable=1"); err != nil {
		tb.Fatal(err)
	}
	tx, err := dst.Begin()
	if err != nil {
		tb.Fatal(err)
	}
	defer tx.Rollback()
	if _, err := tx.Exec(`
		CREATE TABLE metadata(name TEXT, value TEXT);
		INSERT INTO metadata SELECT name, value FROM source.metadata;
		CREATE TABLE tiles(zoom_level INTEGER, tile_column INTEGER, tile_row INTEGER, tile_data BLOB);
		INSERT INTO tiles SELECT zoom_level, tile_column, tile_row, tile_data FROM source.tiles;
		CREATE UNIQUE INDEX tiles_zxy ON tiles(zoom_level, tile_column, tile_row);
	`); err != nil {
		tb.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		tb.Fatal(err)
	}
}

func directoryBytes(b *testing.B, root string) int64 {
	b.Helper()
	var total int64
	if err := filepath.Walk(root, func(_ string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		if info.Mode().IsRegular() {
			total += info.Size()
		}
		return nil
	}); err != nil {
		b.Fatal(err)
	}
	return total
}
