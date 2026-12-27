package driver

import (
	"database/sql"
	"math"
	"testing"
)

func TestFTS5SearchDifferential(t *testing.T) {
	tiny, sqlite := sqliteDiffOpenPair(t)
	mustExec := func(db *sql.DB, q string, args ...any) {
		t.Helper()
		if _, err := db.Exec(q, args...); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	mustExec(tiny, "CREATE TABLE places (id INT PRIMARY KEY, title TEXT, body TEXT, label TEXT)")
	mustExec(sqlite, "CREATE VIRTUAL TABLE places USING fts5(id UNINDEXED, title, body, label UNINDEXED, tokenize='unicode61 remove_diacritics 2')")
	insert := func(id int, title, body any) {
		for _, db := range []*sql.DB{tiny, sqlite} {
			mustExec(db, "INSERT INTO places VALUES(?, ?, ?, 'hidden')", id, title, body)
		}
	}
	insert(1, "Café Am Markt", "the old town, München")
	insert(2, "Cafe\u0301", "MARKT Markt, Marken")
	insert(3, "Münchner Straße", "Am Markt")
	insert(4, "A 7", "Bäckerei Straße")
	insert(5, "Café", "am Markt")
	insert(6, nil, "")
	insert(7, "東京", "東京 7")
	insert(8, "Café", "Café, Café")
	insert(9, "Straßen", "Theater")
	insert(10, "The Old", "Town")
	tq, err := tiny.Prepare("SELECT id, _fts_score FROM FTS5_SEARCH('places', ?, ?, 'title', 'body') ORDER BY _fts_rank")
	if err != nil {
		t.Fatal(err)
	}
	defer tq.Close()
	sq, err := sqlite.Prepare("SELECT id, bm25(places) FROM places WHERE places MATCH ? ORDER BY bm25(places),rowid LIMIT ?")
	if err != nil {
		t.Fatal(err)
	}
	defer sq.Close()
	type hit struct {
		id    int
		score float64
	}
	query := func(stmt *sql.Stmt, match string, k int) []hit {
		t.Helper()
		rows, err := stmt.Query(match, k)
		if err != nil {
			t.Fatalf("%q: %v", match, err)
		}
		defer rows.Close()
		var result []hit
		for rows.Next() {
			var h hit
			if err := rows.Scan(&h.id, &h.score); err != nil {
				t.Fatal(err)
			}
			result = append(result, h)
		}
		if err := rows.Err(); err != nil {
			t.Fatal(err)
		}
		return result
	}
	check := func(tq, sq *sql.Stmt, match string, k int) {
		t.Helper()
		got, want := query(tq, match, k), query(sq, match, k)
		if len(got) != len(want) {
			t.Fatalf("%q: %v want %v", match, got, want)
		}
		for i, h := range got {
			if h.id != want[i].id || math.Abs(h.score+want[i].score) > 1e-12 {
				t.Errorf("%q: %v want (negative score) %v", match, got, want)
				break
			}
		}
	}
	for _, match := range []string{"cafe", "Café", "muNch*", "7", "a", "the", "東京", "backerei", "hidden", "straße", "straß*", "mar*", "the old", `"old town"`, `"am mar"*`, `"cafe am"`, `("mün" * OR "cafe"*) AND ("ma"* OR straß*)`, "(mun* OR cafe*) AND markt", "cafe OR markt", "cafe OR markt AND straße"} {
		check(tq, sq, match, 20)
	}
	check(tq, sq, "cafe", 2)
	for _, db := range []*sql.DB{tiny, sqlite} {
		mustExec(db, "UPDATE places SET title='Bistro' WHERE id=2")
		mustExec(db, "DELETE FROM places WHERE id=1")
	}
	insert(11, "cafeteria", "München")
	check(tq, sq, "caf*", 20)
	check(tq, sq, "bistro", 20)
	check(tq, sq, "mun*", 20)

	// A single indexed field can resolve phrases directly from token IDs.
	// Compare overlap counts, prefix ranking and index maintenance to FTS5.
	mustExec(tiny, "CREATE TABLE chunks (id INT PRIMARY KEY, body TEXT)")
	mustExec(sqlite, "CREATE VIRTUAL TABLE chunks USING fts5(id UNINDEXED, body)")
	for _, db := range []*sql.DB{tiny, sqlite} {
		mustExec(db, `INSERT INTO chunks VALUES (1,'café cafe café north'), (2,'cafe cafe'),
			(3, 'cafe northeast cafe north'), (4, 'north cafe'), (5, NULL)`)
	}
	tinyChunks, err := tiny.Prepare("SELECT id, _fts_score FROM FTS5_SEARCH('chunks', ?, ?, 'body') ORDER BY _fts_rank")
	if err != nil {
		t.Fatal(err)
	}
	defer tinyChunks.Close()
	sqliteChunks, err := sqlite.Prepare("SELECT id, bm25(chunks) FROM chunks WHERE chunks MATCH ? ORDER BY bm25(chunks),rowid LIMIT ?")
	if err != nil {
		t.Fatal(err)
	}
	defer sqliteChunks.Close()
	check(tinyChunks, sqliteChunks, `"cafe cafe"`, 10)
	check(tinyChunks, sqliteChunks, `"cafe nor"*`, 10)
	check(tinyChunks, sqliteChunks, `"cafe north" OR "north cafe"`, 10)
	for _, db := range []*sql.DB{tiny, sqlite} {
		mustExec(db, "UPDATE chunks SET body='north cafe cafe' WHERE id=2")
		mustExec(db, "DELETE FROM chunks WHERE id=1")
	}
	check(tinyChunks, sqliteChunks, `"cafe cafe"`, 10)
	check(tinyChunks, sqliteChunks, `"north cafe"`, 10)
}

func TestFTS5SearchFiltered(t *testing.T) {
	db, _ := sqliteDiffOpenPair(t)
	for _, q := range []string{
		"CREATE TABLE docs (id INT PRIMARY KEY, body TEXT, team TEXT)",
		"INSERT INTO docs VALUES (1,'café café café','red'),(2,'Cafe north','blue'),(3,'Museum','blue')",
	} {
		if _, err := db.Exec(q); err != nil {
			t.Fatal(err)
		}
	}
	var id int
	var score float64
	q := "SELECT id, _fts_score FROM FTS5_SEARCH_FILTERED('docs', ?, 1, ?, 'body')"
	if err := db.QueryRow(q, "cafe*", `{"pre_filter":{"equals":{"team":"blue"}}}`).Scan(&id, &score); err != nil || id != 2 {
		t.Fatalf("filtered hit %d, %v", id, err)
	}
	if _, err := db.Exec("UPDATE docs SET body='unrelated' WHERE id=1"); err != nil {
		t.Fatal(err)
	}
	var after float64
	if err := db.QueryRow(q, "cafe*", `{"pre_filter":{"equals":{"team":"blue"}}}`).Scan(&id, &after); err != nil || after != score {
		t.Fatalf("score %g -> %g, %v", score, after, err)
	}
	if err := db.QueryRow(q, "cafe*", `{"pre_filter":{"allowed_row_ids":[]}}`).Scan(&id, &after); err != sql.ErrNoRows {
		t.Fatalf("empty allowlist: %v", err)
	}
	for _, match := range []string{"cafe OR", "(cafe", "cafe)", `"cafe`, "body:cafe", "cafe NOT north", "*", "cafe AND ()", "NEAR(cafe north)", "(cafe) north"} {
		if err := db.QueryRow(q, match, `{"pre_filter":{"equals":{"team":"blue"}}}`).Scan(&id, &score); err == nil || err == sql.ErrNoRows {
			t.Fatalf("accepted %q", match)
		}
	}
}
