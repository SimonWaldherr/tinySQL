package driver

import (
	"bytes"
	"database/sql"
	"errors"
	"testing"
)

func TestPagedSequencePreparedReads(t *testing.T) {
	dsn := "file:" + t.TempDir() + "?mode=paged_index"
	writer, err := sql.Open("tinysql", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer writer.Close()
	if _, err := writer.Exec("CREATE TABLE samples (id INT, payload BLOB, score INT)"); err != nil {
		t.Fatal(err)
	}
	blob := bytes.Repeat([]byte{9}, 80<<10)
	for id := 21; id <= 29; id++ {
		if _, err := writer.Exec("INSERT INTO samples VALUES (?, ?, ?)", id, blob, id*2); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := writer.Exec("CREATE UNIQUE INDEX samples_id ON samples(id)"); err != nil {
		t.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	db, err := sql.Open("tinysql", dsn+"&read_only=1")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	point, err := db.Prepare("SELECT * FROM samples WHERE id = ?")
	if err != nil {
		t.Fatal(err)
	}
	defer point.Close()
	for _, key := range []int{24, 20, 29, 30, 24} {
		var id, score int
		var payload []byte
		err := point.QueryRow(key).Scan(&id, &payload, &score)
		if key < 21 || key > 29 {
			if !errors.Is(err, sql.ErrNoRows) {
				t.Fatalf("id %d: %v", key, err)
			}
			continue
		}
		if err != nil || id != key || score != 2*id || !bytes.Equal(payload, blob) {
			t.Fatalf("id %d: got %d,%d, length %d: %v", key, id, score, len(payload), err)
		}
		payload[0]++
	}
	page, err := db.Prepare("SELECT score AS value, id FROM samples WHERE id BETWEEN ? AND ? ORDER BY id DESC LIMIT 2 OFFSET 1")
	if err != nil {
		t.Fatal(err)
	}
	defer page.Close()
	for _, tc := range []struct {
		lo, hi int
		want   []int
	}{
		{21, 29, []int{28, 27}}, {23, 22, nil}, {20, 22, []int{21}}, {27, 33, []int{28, 27}},
	} {
		rows, err := page.Query(tc.lo, tc.hi)
		if err != nil {
			t.Fatal(err)
		}
		n := 0
		for rows.Next() {
			var score, id int
			if err := rows.Scan(&score, &id); err != nil || n >= len(tc.want) || id != tc.want[n] || score != id*2 {
				rows.Close()
				t.Fatalf("%v: row %d: got %d,%d: %v", tc, n, score, id, err)
			}
			n++
		}
		if err := rows.Err(); err != nil || n != len(tc.want) {
			t.Fatalf("%v: got %d rows: %v", tc, n, err)
		}
	}
}
