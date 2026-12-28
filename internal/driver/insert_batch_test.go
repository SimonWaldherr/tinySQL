package driver

import (
	"testing"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

func TestTryInsertBatch(t *testing.T) {
	db := storage.NewDB()
	defer db.Close()
	pool, err := OpenWithDB(db)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	conn, err := pool.Conn(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	exec := func(query string) {
		t.Helper()
		if _, err := conn.ExecContext(t.Context(), query); err != nil {
			t.Fatal(err)
		}
	}
	exec("CREATE TABLE items (id INT, name TEXT)")
	const insert = "INSERT INTO items VALUES (?, ?)"
	rows := [][]any{{int64(1), "one"}, {int64(2), "two"}}
	check := func(query string, want bool) {
		t.Helper()
		used, err := TryInsertBatch(conn, query, len(rows), func(i int) []any { return rows[i] })
		if err != nil || used != want {
			t.Fatalf("%s: used=%t, want %t, err=%v", query, used, want, err)
		}
	}
	check(insert, true)
	check("INSERT INTO items VALUES (? + 1, ?)", false)
	check("INSERT INTO items VALUES (?, ?) RETURNING id", false)
	rows[1] = []any{int64(3)}
	check(insert, false)
	rows[1] = []any{int64(3), int64(4)}
	check(insert, false)
	rows[1] = []any{int64(3), "three"}
	exec("CREATE INDEX item_name ON items(name)")
	check(insert, false)
	var count int
	if err := conn.QueryRowContext(t.Context(), "SELECT COUNT(*) FROM items").Scan(&count); err != nil || count != 2 {
		t.Fatalf("declined batch changed table: count=%d, err=%v", count, err)
	}
}
