package storage

import (
	"math"
	"math/rand"
	"reflect"
	"testing"
)

func BenchmarkBulkNumericPairs(b *testing.B) {
	const n = 1 << 16
	table := NewTable("points", []Column{{Name: "lat", Type: FloatType}, {Name: "lon", Type: FloatType}}, false)
	table.Rows = make([][]any, n)
	rng := rand.New(rand.NewSource(42))
	for i := range table.Rows {
		table.Rows[i] = []any{48 + rng.Float64(), 11 + rng.Float64()}
	}
	idx := &SecondaryIndex{Name: "coords", Columns: []string{"lat", "lon"}}
	b.ReportAllocs()
	for b.Loop() {
		list, err := table.buildSecondaryIndex(idx)
		if err != nil || list.Len() != n || len(list.bands) == 0 {
			b.Fatalf("incomplete index: %v", err)
		}
	}
}

func TestBulkNumericPairs(t *testing.T) {
	table := NewTable("points", []Column{{Name: "lat", Type: FloatType}, {Name: "lon", Type: FloatType}}, false)
	for i := range 8192 {
		table.Rows = append(table.Rows, []any{float64(8 - i%17), float64(i%13 - 6)})
	}
	table.Rows[57] = []any{math.Copysign(0, -1), 0.0}
	table.Rows[58] = []any{math.Inf(-1), math.Inf(1)}
	table.Rows[59] = []any{int64(math.MinInt64), int(math.MaxInt)}
	table.Rows[60] = []any{1, int64(9007199254740993)}
	table.Rows[61] = []any{1, math.Float64frombits(0xfff8000000000001)}
	table.Rows[62] = []any{1, math.Float64frombits(0x7ff8000000000001)}
	table.Rows[63] = []any{int64(1), int64(-1)}
	table.Rows[64] = []any{int64(math.MaxInt64), int(-1)}
	index := &SecondaryIndex{Name: "bbox", Columns: []string{"lat", "lon"}}
	check := func() {
		t.Helper()
		expected := NewSkipList()
		for i, row := range table.Rows {
			expected.Insert(CanonicalIndexKey(row), i)
		}
		got, err := table.buildSecondaryIndex(index)
		if err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(got.All(), expected.All()) || got.mutations != expected.mutations {
			t.Fatal("bulk build differs from incremental inserts")
		}
	}
	check()
	index.Unique = true
	if _, err := table.buildSecondaryIndex(index); err == nil {
		t.Fatal("unique build accepted duplicate coordinates")
	}
	index.Unique = false
	table.Rows[8000][0] = nil
	table.Rows[8001][1] = "unknown"
	check()
	table.Rows[8002] = []any{1.0}
	if _, err := table.buildSecondaryIndex(index); err == nil {
		t.Fatal("accepted a short row")
	}
}

func TestBulkNumericPairEdits(t *testing.T) {
	const n = 4099
	table := NewTable("points", []Column{{Name: "x", Type: IntType}, {Name: "y", Type: IntType}}, false)
	for id := range n {
		table.Rows = append(table.Rows, []any{n - id, id % 17})
	}
	list, err := table.buildSecondaryIndex(&SecondaryIndex{Name: "xy", Columns: []string{"x", "y"}})
	if err != nil {
		t.Fatal(err)
	}
	key := func(id int) []byte { return CanonicalIndexKey(table.Rows[id]) }
	checkDetached := func(links []*skipListNode) {
		t.Helper()
		for _, next := range links {
			if next != nil {
				t.Fatal("unlinked tower retained a successor")
			}
		}
	}
	twin := list.Clone()
	list.startJournal()
	// Grow one posting, then remove a different key in the same block.
	list.Insert(key(32), n)
	links := list.seekGE(key(30)).forward
	if !list.Remove(key(30), 30) {
		t.Fatal("failed to remove numeric key")
	}
	checkDetached(links)
	if !list.replayJournalOnto(twin) || !reflect.DeepEqual(list.All(), twin.All()) {
		t.Fatal("posting growth or removal affected neighboring keys")
	}
	// Renumber across several blocks, keeping only the later duplicate.
	links = list.seekGE(key(33)).forward
	removed := []int{32, 33, 127, 128, 1024, 2048, 4096}
	list.renumberAfterRemoval(removed)
	checkDetached(links)
	twin.renumberAfterRemoval(removed)
	if !reflect.DeepEqual(list.All(), twin.All()) {
		t.Fatal("renumbering diverged from independent nodes")
	}
	checkSkipListShape(t, list)
}
