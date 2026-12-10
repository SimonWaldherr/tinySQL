package main

import (
	"database/sql"
	"path/filepath"
	"testing"

	tinysql "github.com/SimonWaldherr/tinySQL"
)

func BenchmarkSQLiteMigrationExport(b *testing.B) {
	const rowCount = 10000
	src := tinysql.NewDB()
	defer src.Close()
	readings := tinysql.NewTable("readings", []tinysql.Column{
		{Name: "id", Type: tinysql.IntType}, {Name: "name", Type: tinysql.TextType},
		{Name: "amount", Type: tinysql.Float64Type}, {Name: "payload", Type: tinysql.BlobType},
	}, false)
	readings.Rows = make([][]any, rowCount)
	for i := range readings.Rows {
		readings.Rows[i] = []any{i, "sensor", float64(i) / 16, []byte{0, 3, 5, 0xff}}
	}
	if err := src.Put("default", readings); err != nil {
		b.Fatal(err)
	}
	stmt, err := tinysql.ParseSQL("SELECT * FROM readings")
	if err != nil {
		b.Fatal(err)
	}
	dst, err := sql.Open("sqlite", filepath.Join(b.TempDir(), "target.sqlite"))
	if err != nil {
		b.Fatal(err)
	}
	defer dst.Close()
	if _, err := dst.Exec(`CREATE TABLE target (id INTEGER, name TEXT, amount REAL, payload BLOB)`); err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()
	for b.Loop() {
		count, err := exportExternalQuery(b.Context(), src, "default", stmt, dst, "sqlite", "target", false)
		if err != nil || count != rowCount {
			b.Fatalf("exported %d of %d rows: %v", count, rowCount, err)
		}
		b.StopTimer()
		if _, err := dst.Exec(`DELETE FROM target`); err != nil {
			b.Fatal(err)
		}
		b.StartTimer()
	}
}
