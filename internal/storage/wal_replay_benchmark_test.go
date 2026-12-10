package storage

import (
	"bufio"
	"encoding/gob"
	"os"
	"path/filepath"
	"testing"
)

func BenchmarkWALReplayRowDeltas(b *testing.B) {
	const transactions = 4096
	path := filepath.Join(b.TempDir(), "readings.wal")
	f, err := os.Create(path)
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = f.Close() })
	writer := bufio.NewWriter(f)
	encoder := gob.NewEncoder(writer)
	cols := []diskColumn{{Name: "id", Type: IntType}, {Name: "label", Type: TextType}, {Name: "value", Type: Float64Type}}
	seq := uint64(0)
	for i := range transactions {
		delta := diskTable{Name: "readings", Cols: cols, Rows: [][]any{{i, "measurement", float64(i)}}}
		records := []walRecord{
			{Type: walRecordBegin},
			{Type: walRecordAppendRows, Tenant: "default", Table: &delta},
			{Type: walRecordCommit},
		}
		if i%2 == 1 {
			// Update the row from the preceding transaction.
			delta.Rows[0][0] = i - 1
			records[1].Type = walRecordUpdateRows
			records[1].RowIndexes = []int{i / 2}
		}
		for j := range records {
			seq++
			records[j].Seq = seq
			records[j].TxID = uint64(i + 1)
			if err := encoder.Encode(&records[j]); err != nil {
				b.Fatal(err)
			}
		}
	}
	if err := writer.Flush(); err != nil {
		b.Fatal(err)
	}
	if err := f.Close(); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	for b.Loop() {
		db := NewDB()
		_, _, commits, truncated, err := replayWAL(db, path, 0, true)
		if err != nil || truncated || commits != transactions {
			b.Fatalf("replay returned %d commits, truncated=%t, err=%v", commits, truncated, err)
		}
		table, err := db.Get("default", "readings")
		if err != nil || len(table.Rows) != transactions/2 || table.Rows[0][2] != float64(1) {
			b.Fatalf("incorrect recovered rows: %v", err)
		}
	}
}
