package benchmarks

import "testing"

// Use the same non-covering index and prepared query in both drivers. Move
// the viewport between calls and verify every ID in the requested page.
func BenchmarkParityCoordinatePage(b *testing.B) {
	const n = 256 * 512
	for _, e := range []struct{ name, driver, dsn string }{
		{"tinySQL", "tinysql", "mem://?tenant=default"},
		{"SQLite", "sqlite", ":memory:"},
	} {
		b.Run(e.name, func(b *testing.B) {
			db := openParity(b, e.driver, e.dsn)
			mustExec(b, db, "CREATE TABLE tiles (z INT, x INT, y INT, id INT)")
			tx, err := db.Begin()
			if err != nil {
				b.Fatal(err)
			}
			defer tx.Rollback()
			insert, err := tx.Prepare("INSERT INTO tiles VALUES (12, ?, ?, ?)")
			if err != nil {
				b.Fatal(err)
			}
			for i := range n {
				id := i * 73 % n
				if _, err := insert.Exec(id/512, id%512, id); err != nil {
					b.Fatal(err)
				}
			}
			if err := insert.Close(); err != nil {
				b.Fatal(err)
			}
			if err := tx.Commit(); err != nil {
				b.Fatal(err)
			}
			mustExec(b, db, "CREATE UNIQUE INDEX coordinates ON tiles (z,x,y)")
			query, err := db.Prepare("SELECT id FROM tiles WHERE z=? AND x BETWEEN ? AND ? AND y BETWEEN ? AND ? ORDER BY x,y LIMIT 32 OFFSET 7")
			if err != nil {
				b.Fatal(err)
			}
			defer query.Close()
			read := func(x, y int) {
				rows, err := query.Query(12, x, x+191, y, y+383)
				if err != nil {
					b.Fatal(err)
				}
				defer rows.Close()
				var id, count int
				for rows.Next() {
					if err := rows.Scan(&id); err != nil || id != x*512+y+7+count {
						b.Fatalf("viewport (%d,%d), row %d: id=%d, error %v", x, y, count, id, err)
					}
					count++
				}
				if err := rows.Err(); err != nil || count != 32 {
					b.Fatalf("rows=%d, error %v", count, err)
				}
			}
			read(32, 64)
			i := 0
			b.ReportAllocs()
			for b.Loop() {
				read(i%65, i*37%129)
				i++
			}
		})
	}
}
