package storage

import (
	"math"
	"slices"
	"testing"
)

func TestPagedCursorSkipsNumericRuns(t *testing.T) {
	cfg := StorageConfig{Mode: ModePagedIndex, Path: t.TempDir(), MaxMemoryBytes: 2 << 20}
	writer, err := OpenDB(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer writer.Close()

	table := NewTable("points", []Column{
		{Name: "kind", Type: TextType}, {Name: "x", Type: IntType},
		{Name: "y", Type: IntType}, {Name: "z", Type: IntType}, {Name: "id", Type: IntType},
	}, false)
	// Insert in key order. Unknown coordinates still need the residual
	// predicate. A posting inside the window spans several result batches.
	var want []int64
	add := func(x int, y any, z int, keep bool) {
		id := int64(len(table.Rows))
		table.Rows = append(table.Rows, []any{"poi", x, y, z, id})
		if keep {
			want = append(want, id)
		}
	}
	add(1, nil, 0, true)
	for y := -2000; y <= 2000; y++ {
		add(1, y, 0, y >= 0 && y <= 1)
		if y == 0 {
			for range 7 {
				add(1, y, 1, true)
			}
		}
	}
	add(1, int64(math.MaxInt64), 1, false)
	add(1, 0.5, 0, true)
	add(1, "other", 0, true)
	// More than the key-visit budget. The cursor must resume even if a
	// batch contains no IDs and each seek advances by just one key.
	for x := 2; x < 2200; x++ {
		add(x, -1, 0, false)
	}
	add(2200, 1, 0, true)
	if err := table.CreateSecondaryIndex("xy", []string{"kind", "x", "y", "z"}, false); err != nil {
		t.Fatal(err)
	}
	if err := writer.Backend().SaveTable("default", table); err != nil {
		t.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	cfg.ReadOnly = true
	reader, err := OpenDB(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()

	for _, idsOnly := range []bool{false, true} {
		prefix := CanonicalIndexKey([]any{"poi"})
		cursor, ok, err := reader.OpenPagedIndexRangeCursor("default", "points", "xy", prefix, append(prefix, 0xff))
		if !ok || err != nil {
			t.Fatalf("open cursor: %v", err)
		}
		cursor.FilterNextComponent(len(prefix), IndexNextBounds{
			Lo: IndexRangeBound{Value: -1}, Hi: IndexRangeBound{Value: 1, Inclusive: true},
		})
		visits := 0
		seek := cursor.interval.Seek
		cursor.interval.Seek = func(key []byte) []byte {
			visits++
			return seek(key)
		}
		var got []int64
		var dst [3]int64
		for !cursor.Done() {
			if idsOnly {
				ids, err := cursor.NextRowIDs(dst[:])
				if err != nil {
					t.Fatal(err)
				}
				got = append(got, ids...)
			} else {
				rows, err := cursor.NextBatch(len(dst))
				if err != nil {
					t.Fatal(err)
				}
				for _, row := range rows {
					got = append(got, int64(row[4].(float64)))
				}
			}
			if visits > 2300 {
				t.Fatalf("visited %d keys, expected to skip the long runs", visits)
			}
		}
		if !slices.Equal(got, want) {
			t.Fatalf("IDs only %t: got %v, want %v", idsOnly, got, want)
		}
		if stats := reader.BackendStats(); stats.PinnedPages != 0 || stats.TransientFrames != 0 || stats.LoadCount != 0 {
			t.Fatalf("cursor retained pages or loaded the table: %+v", stats)
		}
	}
}
