package driver_test

import (
	"bytes"
	"database/sql"
	"testing"

	"github.com/SimonWaldherr/tinySQL/testutil"
)

func BenchmarkNamedPreparedQuery(b *testing.B) {
	db := testutil.Open(b)
	for _, query := range []string{
		"CREATE TABLE named_items (id INT, kind TEXT, label TEXT)",
		"CREATE UNIQUE INDEX named_items_key ON named_items (id, kind)",
		"INSERT INTO named_items VALUES (42, 'book', 'one')",
	} {
		if _, err := db.ExecContext(b.Context(), query); err != nil {
			b.Fatal(err)
		}
	}
	stmt, err := db.PrepareContext(b.Context(), "SELECT label FROM named_items WHERE id = :id AND kind = :kind")
	if err != nil {
		b.Fatal(err)
	}
	defer stmt.Close()
	id, kind := sql.Named("id", 42), sql.Named("kind", "book")
	for _, sample := range []struct {
		name string
		args []any
	}{
		{"ordered", []any{id, kind}},
		{"reversed", []any{kind, id}},
	} {
		b.Run(sample.name, func(b *testing.B) {
			var label string
			b.ReportAllocs()
			for b.Loop() {
				if err := stmt.QueryRowContext(b.Context(), sample.args...).Scan(&label); err != nil {
					b.Fatal(err)
				}
			}
			if label != "one" {
				b.Fatalf("label = %q, want one", label)
			}
		})
	}
}

func BenchmarkNumberedDriverQuery(b *testing.B) {
	for _, q := range []struct{ name, sql string }{
		{"question", "SELECT ? AS payload, ? AS label"},
		{"numbered", "SELECT $1 AS payload, $2 AS label"},
		{"repeated", "SELECT $2 AS label, $1 AS payload, $2 AS echoed"},
	} {
		b.Run(q.name, func(b *testing.B) {
			db := testutil.Open(b)
			payload := bytes.Repeat([]byte{0, 1, 2, 255}, 1024)
			var got []byte
			var label, echo string
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				row := db.QueryRowContext(b.Context(), q.sql, payload, "O'Reilly")
				var err error
				if q.name == "repeated" {
					err = row.Scan(&label, &got, &echo)
				} else {
					err = row.Scan(&got, &label)
				}
				if err != nil {
					b.Fatal(err)
				}
			}
			b.StopTimer()
			if !bytes.Equal(got, payload) || label != "O'Reilly" {
				b.Fatal("incorrect result")
			}
		})
	}
}
