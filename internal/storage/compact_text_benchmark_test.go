package storage

import (
	"bytes"
	"io"
	"strconv"
	"testing"
)

func BenchmarkCompactGobText(b *testing.B) {
	for _, distinct := range []int{1, 8, 8192} {
		b.Run(strconv.Itoa(distinct), func(b *testing.B) {
			rows := make([][]any, compactGobMaxBlockRows)
			values := make([]string, len(rows))
			for i := range rows {
				rows[i] = make([]any, 1)
				values[i] = "category-" + strconv.Itoa(i%distinct)
			}
			b.ReportAllocs()
			for b.Loop() {
				fillCompactGobText(rows, 0, nil, values)
			}
		})
	}
}

func BenchmarkGobSnapshotIO(b *testing.B) {
	db := NewDB()
	defer db.Close()
	table := NewTable("items", []Column{{Name: "id", Type: IntType}, {Name: "data", Type: JsonType}}, false)
	table.Rows = [][]any{{1, `{"x":1}`}}
	if err := db.Put("default", table); err != nil {
		b.Fatal(err)
	}
	data, err := SaveToBytes(db)
	if err != nil {
		b.Fatal(err)
	}
	b.Run("write", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if err := SaveToWriter(db, io.Discard); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("read", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			got, err := LoadFromReader(struct{ io.Reader }{bytes.NewReader(data)})
			if err != nil {
				b.Fatal(err)
			}
			got.Close()
		}
	})
	b.Run("captureJSON", func(b *testing.B) {
		table.Rows = make([][]any, 8192)
		for i := range table.Rows {
			table.Rows[i] = []any{i, `{"x":1}`}
		}
		b.ReportAllocs()
		for b.Loop() {
			tables, _ := snapshotForCheckpoint(db)
			if len(tables[0].Rows) != 8192 {
				b.Fatal("incomplete snapshot")
			}
		}
	})
}
