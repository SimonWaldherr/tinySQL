package driver

import (
	"bytes"
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"io"
	"testing"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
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

func TestPagedSequenceBatches(t *testing.T) {
	dir := t.TempDir()
	w, err := storage.OpenPagedArtifactBuilder(dir, 2<<20, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	table := storage.NewTable("samples", []storage.Column{{Name: "id", Type: storage.IntType}, {Name: "data", Type: storage.BlobType}}, false)
	if err := table.CreateSecondaryIndex("by_id", []string{"id"}, true); err != nil {
		t.Fatal(err)
	}
	if err := w.Backend().SaveTable("default", table); err != nil {
		t.Fatal(err)
	}
	records := make([][]any, 2345)
	for i := range records {
		size := 8
		if i%83 == 0 {
			size = 160 << 10
		}
		records[i] = []any{int64(i), bytes.Repeat([]byte{byte(i)}, size)}
	}
	if ok, err := w.AppendRowsFast("default", "samples", records); !ok || err != nil {
		t.Fatalf("append: %t %v", ok, err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	db, err := sql.Open("tinysql", "file:"+dir+"?mode=paged_index&read_only=1&pool_readers=1&max_memory_bytes=128KiB")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := t.Context()
	connection, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer connection.Close()
	err = connection.Raw(func(raw any) error {
		c := raw.(*conn)
		for _, projection := range []string{"id", "*", "data AS a, id, data AS b"} {
			for _, order := range []string{"ASC", "DESC"} {
				query := "SELECT " + projection + " FROM samples WHERE id BETWEEN ? AND ? ORDER BY id " + order + " LIMIT 2203 OFFSET 9"
				st, err := c.PrepareContext(ctx, query)
				if err != nil {
					return err
				}
				defer st.Close()
				open := func(ctx context.Context, lo int64) *sequenceRows {
					r, err := st.(driver.StmtQueryContext).QueryContext(ctx, []driver.NamedValue{{Ordinal: 1, Value: lo}, {Ordinal: 2, Value: int64(2300)}})
					if err != nil {
						t.Fatal(err)
					}
					stream, ok := r.(*sequenceRows)
					if !ok || stream.batch.RowCount > 128 || stream.cursor.Done() {
						t.Fatalf("%s: unexpected initial result %T", query, r)
					}
					return stream
				}
				rows := open(ctx, 1)
				// Rebind the same prepared query with the first cursor still open.
				child, cancel := context.WithCancel(ctx)
				other := open(child, 42)
				cancel()
				dest := make([]driver.Value, len(rows.Columns()))
				if err := other.Next(dest); !errors.Is(err, context.Canceled) {
					t.Fatalf("cancel: %v", err)
				}
				if err := other.Close(); err != nil || other.batch != nil || other.cursor != nil {
					t.Fatalf("early close: %v", err)
				}
				if len(c.srv.readerPool) != 0 {
					t.Fatal("paused cursor retained a reader")
				}
				for i := range 2203 {
					if err := rows.Next(dest); err != nil {
						t.Fatalf("%s row %d: %v", query, i, err)
					}
					id := 10 + i
					if order == "DESC" {
						id = 2300 - 9 - i
					}
					key := 0
					if len(dest) == 3 {
						key = 1
					}
					if dest[key] != int64(id) {
						t.Fatalf("%s row %d: got %v want %d", query, i, dest[key], id)
					}
					if len(dest) > 1 {
						data := dest[len(dest)-1].([]byte)
						if !bytes.Equal(data, records[id][1].([]byte)) {
							t.Fatalf("payload at %d", id)
						}
						data[0]++
						if key == 1 && dest[0].([]byte)[0] != byte(id) {
							t.Fatal("duplicate columns share a BLOB")
						}
					}
				}
				if err := rows.Next(dest); err != io.EOF {
					t.Fatalf("at end: %v", err)
				}
				if err := rows.Close(); err != nil {
					return err
				}
				if err := rows.Next(dest); err != io.EOF {
					t.Fatalf("closed: %v", err)
				}
				if stats := c.currentDB().BackendStats(); stats.PinnedPages != 0 || stats.LoadCount != 0 {
					t.Fatalf("unexpected pins or load: %+v", stats)
				}
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}
