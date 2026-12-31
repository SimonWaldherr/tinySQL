package benchmarks

import (
	"database/sql"
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	"github.com/SimonWaldherr/tinySQL/internal/sqlitetest"
	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

func BenchmarkKeyedProfiles(b *testing.B) {
	benchmarkKeyedProfiles(b, 16_384)
}

func BenchmarkMillionKeyedProfiles(b *testing.B) {
	benchmarkKeyedProfiles(b, 1_000_000)
}

// Exercise the same prepared lookups and document replacements through both
// drivers. Probe keys with a stride independent of physical insertion order.
func benchmarkKeyedProfiles(b *testing.B, count int) {
	keys := make([]string, count)
	for i := range keys {
		keys[i] = fmt.Sprintf("item:%06d", i)
	}
	for _, engine := range []struct{ name, driver, dsn, kv, docs, field string }{
		{"tinySQL", "tinysql", "mem://?tenant=default", "CREATE VIRTUAL TABLE kv USING keyvalue",
			"CREATE VIRTUAL TABLE docs USING document", "JSON_GET(document, ?)"},
		{"SQLite", "sqlite", ":memory:", "CREATE TABLE kv (key TEXT PRIMARY KEY, value BLOB) WITHOUT ROWID",
			"CREATE TABLE docs (id TEXT PRIMARY KEY, document TEXT NOT NULL CHECK(json_valid(document))) WITHOUT ROWID",
			"json_extract(document, ?)"},
	} {
		b.Run(engine.name, func(b *testing.B) {
			db := openParity(b, engine.driver, engine.dsn)
			mustExec(b, db, engine.kv)
			mustExec(b, db, engine.docs)
			const doc = `{"meta":{"a":"first","b":"second"},"labels":["north","south"],"note":"%s"}`
			large := fmt.Sprintf(doc, strings.Repeat("x", 2048))
			small := fmt.Sprintf(doc, "short")
			tx, err := db.Begin()
			if err != nil {
				b.Fatal(err)
			}
			defer tx.Rollback()
			for _, key := range keys {
				if _, err := tx.Exec("INSERT INTO kv VALUES (?, ?)", key, []byte(key)); err != nil {
					b.Fatal(err)
				}
				if _, err := tx.Exec("INSERT INTO docs VALUES (?, ?)", key, small); err != nil {
					b.Fatal(err)
				}
			}
			if err := tx.Commit(); err != nil {
				b.Fatal(err)
			}
			benchmarkKeyBlock(b, db, keys, "Get", "SELECT value FROM kv WHERE key IN (%s) ORDER BY key", 32)
			benchmarkKeyBlock(b, db, keys, "Get", "SELECT value FROM kv WHERE key IN (%s) ORDER BY key", 256)
			b.Run("Field", func(b *testing.B) {
				paths := [2]string{"meta.a", "meta.b"}
				if engine.driver == "sqlite" {
					paths = [2]string{"$.meta.a", "$.meta.b"}
				}
				stmt, err := db.Prepare("SELECT " + engine.field + " AS field FROM docs WHERE id = ?")
				if err != nil {
					b.Fatal(err)
				}
				defer stmt.Close()
				var got string
				i := 0
				b.ReportAllocs()
				for b.Loop() {
					err := stmt.QueryRow(paths[i%2], keys[i*73%count]).Scan(&got)
					if err != nil || got != [2]string{"first", "second"}[i%2] {
						b.Fatalf("field = %q, err=%v", got, err)
					}
					i++
				}
			})
			b.Run("Replace", func(b *testing.B) {
				stmt, err := db.Prepare("INSERT INTO docs VALUES (?, ?) ON CONFLICT (id) DO UPDATE SET document = excluded.document")
				if err != nil {
					b.Fatal(err)
				}
				defer stmt.Close()
				i := 0
				b.ReportAllocs()
				for b.Loop() {
					if _, err := stmt.Exec(keys[i*73%count], large); err != nil {
						b.Fatal(err)
					}
					i++
				}
			})
		})
	}
}

func benchmarkKeyBlock(b *testing.B, db *sql.DB, keys []string, name, query string, width int) {
	benchmarkKeyPage(b, db, keys, fmt.Sprintf("%s%d", name, width), query, width, 0, width)
}

func benchmarkKeyPage(b *testing.B, db *sql.DB, keys []string, name, query string, width, offset, size int) {
	b.Run(name, func(b *testing.B) {
		stmt, err := db.Prepare(fmt.Sprintf(query, "?"+strings.Repeat(",?", width-1)))
		if err != nil {
			b.Fatal(err)
		}
		defer stmt.Close()
		args := make([]any, width)
		step := min(97, len(keys)/width-1)
		i := 0
		b.ReportAllocs()
		for b.Loop() {
			start := i * 73 % (len(keys) - width*step)
			i++
			for j := range args {
				args[width-1-j] = keys[start+j*step]
			}
			rows, err := stmt.Query(args...)
			if err != nil {
				b.Fatal(err)
			}
			n := 0
			var value []byte
			for rows.Next() {
				if err := rows.Scan(&value); err != nil || n >= size || string(value) != keys[start+(offset+n)*step] {
					b.Fatalf("key %d: %s, %v", n, value, err)
				}
				n++
			}
			if err := rows.Err(); err != nil || n != size {
				b.Fatalf("got %d rows: %v", n, err)
			}
		}
	})
}

func BenchmarkReopenedKeyedProfiles(b *testing.B) {
	benchmarkReopenedProfiles(b, 16_384)
}

func BenchmarkMillionReopenedKeyedProfiles(b *testing.B) {
	benchmarkReopenedProfiles(b, 1_000_000)
}

// Close both writers before opening read-only handles. Each document has a
// distinct nested field so the same verifier checks both projections.
func benchmarkReopenedProfiles(b *testing.B, count int) {
	keys := make([]string, count)
	for i := range keys {
		keys[i] = fmt.Sprintf("item:%06d", i)
	}
	for _, name := range []string{"tinySQL", "SQLite"} {
		b.Run(name, func(b *testing.B) {
			dir := b.TempDir()
			var db *sql.DB
			field := "JSON_GET(document, 'meta.key')"
			if name == "tinySQL" {
				writePagedProfiles(b, dir, keys)
				db = openParity(b, "tinysql", "file:"+dir+"?mode=paged_index&read_only=1&max_memory_bytes=32MiB")
			} else {
				path := filepath.Join(dir, "profiles.db")
				writeSQLiteProfiles(b, path, keys)
				db = openParity(b, "sqlite", "file:"+path+"?mode=ro")
				// The paged backend assigns three quarters of its 32 MiB to pages.
				mustExec(b, db, "PRAGMA cache_size=-24576")
				field = "json_extract(document, '$.meta.key')"
			}
			for _, width := range []int{32, 256} {
				benchmarkKeyBlock(b, db, keys, "Get", "SELECT value FROM kv WHERE key IN (%s) ORDER BY key", width)
				benchmarkKeyBlock(b, db, keys, "Field", "SELECT "+field+" AS field FROM docs WHERE id IN (%s) ORDER BY id", width)
			}
			benchmarkKeyPage(b, db, keys, "FieldPage8of256", "SELECT "+field+" AS field FROM docs WHERE id IN (%s) ORDER BY id LIMIT 8 OFFSET 16", 256, 16, 8)
		})
	}
}

func writePagedProfiles(b *testing.B, dir string, keys []string) {
	b.Helper()
	db, err := storage.OpenPagedArtifactBuilder(dir, 32<<20, 0)
	if err != nil {
		b.Fatal(err)
	}
	for _, name := range []string{"kv", "docs"} {
		key := storage.Column{Name: "key", Type: storage.TextType, NotNull: true, Constraint: storage.PrimaryKey}
		value := storage.Column{Name: "value", Type: storage.BlobType}
		if name == "docs" {
			key.Name = "id"
			value = storage.Column{Name: "document", Type: storage.JsonType, StrictJSON: true, NotNull: true}
		}
		table := storage.NewTable(name, []storage.Column{key, value}, false)
		if err := table.CreateSecondaryIndex("__profile_key", []string{key.Name}, true); err != nil {
			b.Fatal(err)
		}
		if err := db.Backend().SaveTable("default", table); err != nil {
			b.Fatal(err)
		}
		const block = 8192
		for start := 0; start < len(keys); start += block {
			rows := make([][]any, 0, block)
			for _, k := range keys[start:min(start+block, len(keys))] {
				var payload any
				if name == "kv" {
					payload = []byte(k)
				} else {
					payload = map[string]any{"meta": map[string]any{"key": k}}
				}
				rows = append(rows, []any{k, payload})
			}
			if ok, err := db.AppendRowsFast("default", name, rows); !ok || err != nil {
				b.Fatalf("append %s: %v", name, err)
			}
		}
	}
	if err := db.Close(); err != nil {
		b.Fatal(err)
	}
}

func writeSQLiteProfiles(b *testing.B, path string, keys []string) {
	b.Helper()
	sqlitetest.Require(b)
	db, err := sql.Open("sqlite", path)
	if err != nil {
		b.Fatal(err)
	}
	mustExec(b, db, "CREATE TABLE kv (key TEXT PRIMARY KEY, value BLOB) WITHOUT ROWID")
	mustExec(b, db, "CREATE TABLE docs (id TEXT PRIMARY KEY, document TEXT NOT NULL CHECK(json_valid(document))) WITHOUT ROWID")
	tx, err := db.Begin()
	if err != nil {
		b.Fatal(err)
	}
	defer tx.Rollback()
	for _, name := range []string{"kv", "docs"} {
		stmt, err := tx.Prepare("INSERT INTO " + name + " VALUES (?, ?)")
		if err != nil {
			b.Fatal(err)
		}
		for _, k := range keys {
			var value any
			if name == "kv" {
				value = []byte(k)
			} else {
				value = `{"meta":{"key":"` + k + `"}}`
			}
			if _, err := stmt.Exec(k, value); err != nil {
				b.Fatal(err)
			}
		}
		if err := stmt.Close(); err != nil {
			b.Fatal(err)
		}
	}
	if err := tx.Commit(); err != nil {
		b.Fatal(err)
	}
	if err := db.Close(); err != nil {
		b.Fatal(err)
	}
}
