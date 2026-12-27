package driver

import (
	"bytes"
	"database/sql"
	"encoding/binary"
	"math"
	"testing"
)

func TestSearchPackedVectorBlob(t *testing.T) {
	db, err := sql.Open("tinysql", "mem://?tenant=default")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec("CREATE TABLE chunks (id INTEGER PRIMARY KEY, body TEXT, embedding BLOB)"); err != nil {
		t.Fatal(err)
	}
	pack := func(x, y float32) []byte {
		data := make([]byte, 8)
		binary.LittleEndian.PutUint32(data, math.Float32bits(x))
		binary.LittleEndian.PutUint32(data[4:], math.Float32bits(y))
		return data
	}
	x, y := pack(1, 0), pack(0, 1)
	bad := [][]byte{{}, {0, 1, 2}, pack(float32(math.Inf(1)), 0), pack(0, float32(math.NaN()))}
	for i, v := range append([][]byte{x, y, x[:4]}, bad...) {
		if _, err := db.Exec("INSERT INTO chunks VALUES (?,?,?)", i+1, "river", v); err != nil {
			t.Fatal(err)
		}
	}
	stmt, err := db.Prepare("SELECT id, embedding FROM VEC_SEARCH('chunks','embedding',?,10,'l2') ORDER BY _vec_rank")
	if err != nil {
		t.Fatal(err)
	}
	defer stmt.Close()
	for _, query := range [][]byte{y, x} {
		rows, err := stmt.Query(query)
		if err != nil {
			t.Fatal(err)
		}
		count := 0
		for rows.Next() {
			var id int
			var data []byte
			if err := rows.Scan(&id, &data); err != nil {
				t.Fatal(err)
			}
			if id < 1 || id > 2 || !bytes.Equal(data, [][]byte{x, y}[id-1]) || (count == 0) != bytes.Equal(data, query) {
				t.Fatalf("query %x returned id=%d BLOB=%x at position %d", query, id, data, count)
			}
			count++
		}
		if err := rows.Err(); err != nil || count != 2 {
			t.Fatalf("got %d matches, %v", count, err)
		}
		rows.Close()
	}
	for _, query := range bad {
		if rows, err := stmt.Query(query); err == nil {
			rows.Close()
			t.Fatalf("accepted malformed query %x", query)
		}
	}
	for _, source := range []string{
		"VEC_SEARCH_FILTERED('chunks','embedding',?,1,'{\"pre_filter\":{\"equals\":{\"body\":\"river\"}}}')",
		"RAG_SEARCH('chunks','embedding',?,1)",
		"HYBRID_SEARCH('chunks','embedding','body','missing',?,1)",
	} {
		var id int
		if err := db.QueryRow("SELECT id FROM "+source, y).Scan(&id); err != nil || id != 2 {
			t.Fatalf("%s: id %d, %v", source, id, err)
		}
	}
	if _, err := db.Exec("UPDATE chunks SET embedding=? WHERE id=2", bad[1]); err != nil {
		t.Fatal(err)
	}
	var id int
	var data []byte
	if err := stmt.QueryRow(y).Scan(&id, &data); err != nil || id != 1 {
		t.Fatalf("after update got id %d, %v", id, err)
	}
}
