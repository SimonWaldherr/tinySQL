package storage

import (
	"slices"
	"testing"
)

func TestPagedAppendPostingLists(t *testing.T) {
	for _, mode := range []string{"wal", "artifact"} {
		t.Run(mode, func(t *testing.T) {
			cfg := StorageConfig{Mode: ModePagedIndex, Path: t.TempDir(), MaxMemoryBytes: 2 << 20}
			var writer *DB
			var err error
			if mode == "artifact" {
				writer, err = OpenPagedArtifactBuilder(cfg.Path, cfg.MaxMemoryBytes, 0)
			} else {
				writer, err = OpenDB(cfg)
			}
			if err != nil {
				t.Fatal(err)
			}
			defer writer.Close()
			table := NewTable("items", []Column{{Name: "id", Type: IntType}, {Name: "bucket", Type: IntType}}, false)
			if err := table.CreateSecondaryIndex("by_bucket", []string{"bucket"}, false); err != nil {
				t.Fatal(err)
			}
			if err := table.CreateSecondaryIndex("by_id", []string{"id"}, true); err != nil {
				t.Fatal(err)
			}
			if err := writer.Backend().SaveTable("default", table); err != nil {
				t.Fatal(err)
			}
			// One frequent key grows from inline storage to several overflow
			// pages. Other keys cross leaf boundaries and recur out of order.
			want := make(map[int][]int64)
			var id int64
			for batch, size := range []int{9, 2600, 2600, 100} {
				rows := make([][]any, size)
				for i := range rows {
					bucket := 0
					if i%3 == 0 {
						bucket = 1 + (i*37)%509
					}
					if batch == 3 {
						bucket = 600 + i%7
					}
					rows[i] = []any{id, bucket}
					want[bucket] = append(want[bucket], id)
					id++
				}
				if ok, err := writer.AppendRowsFast("default", table.Name, rows); !ok || err != nil {
					t.Fatalf("batch %d handled=%t: %v", batch, ok, err)
				}
			}
			if ok, err := writer.AppendRowsFast("default", table.Name, [][]any{{int64(0), 0}}); !ok || err == nil {
				t.Fatal("duplicate id was not rejected")
			}
			if err := writer.Close(); err != nil {
				t.Fatal(err)
			}
			cfg.ReadOnly, cfg.MaxMemoryBytes = true, 64<<10
			reader, err := OpenDB(cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer reader.Close()
			var dst [129]int64
			for bucket, expected := range want {
				key := CanonicalIndexKey([]any{bucket})
				cursor, ok, err := reader.OpenPagedIndexRangeCursor("default", table.Name, "by_bucket", key, key)
				if !ok || err != nil {
					t.Fatalf("open cursor: %v", err)
				}
				var got []int64
				for !cursor.Done() {
					ids, err := cursor.NextRowIDs(dst[:])
					if err != nil {
						t.Fatal(err)
					}
					got = append(got, ids...)
				}
				if !slices.Equal(got, expected) {
					t.Fatalf("bucket %d got %d IDs, want %d in insertion order", bucket, len(got), len(expected))
				}
			}
			if stats := reader.BackendStats(); stats.PinnedPages != 0 || stats.TransientFrames != 0 || stats.LoadCount != 0 {
				t.Fatalf("cursor retained pages or loaded the table: %+v", stats)
			}
		})
	}
}
