package storage

import (
	"bytes"
	"encoding/gob"
	"fmt"
	"reflect"
	"slices"
	"testing"
)

func coldIndex(t testing.TB, n int) *SecondaryIndex {
	t.Helper()
	src := &SecondaryIndex{Name: "cold", Columns: []string{"key"}}
	for i := 0; i < n; i++ {
		src.hydrate().Insert(CanonicalIndexKey([]any{fmt.Sprintf("k%08d", i)}), i)
	}
	src.materialize()
	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(src); err != nil {
		t.Fatal(err)
	}
	var restored SecondaryIndex
	if err := gob.NewDecoder(&buf).Decode(&restored); err != nil {
		t.Fatal(err)
	}
	return &restored
}
func TestColdIndexReadsDoNotHydrate(t *testing.T) {
	idx := coldIndex(t, 1000)
	for _, key := range []string{"k00000000", "k00000500", "missing"} {
		cold := append([]int(nil), idx.lookup(CanonicalIndexKey([]any{key}))...)
		if idx.fast != nil {
			t.Fatal("point read hydrated index")
		}
		reference := idx.clone()
		warm, _ := reference.hydrate().Get(CanonicalIndexKey([]any{key}))
		if !reflect.DeepEqual(cold, warm) {
			t.Fatalf("%s: %v != %v", key, cold, warm)
		}
	}
	idx.hydrate().Insert(CanonicalIndexKey([]any{"new"}), 1000)
	if got := idx.lookup(CanonicalIndexKey([]any{"new"})); len(got) != 1 || got[0] != 1000 {
		t.Fatal(got)
	}
}

func TestColdIndexCopiesOwnKeysAndPostings(t *testing.T) {
	for _, copyIndex := range []struct {
		name string
		copy func(*SecondaryIndex) *SecondaryIndex
	}{
		{"clone", (*SecondaryIndex).clone},
		{"borrow", (*SecondaryIndex).borrow},
		{"encode", func(idx *SecondaryIndex) *SecondaryIndex {
			return materializeSecondaryIndexesForEncode(map[string]*SecondaryIndex{"cold": idx})["cold"]
		}},
	} {
		t.Run(copyIndex.name, func(t *testing.T) {
			original := coldIndex(t, 600)
			original.Entries = append(original.Entries,
				IndexEntry{Key: bytes.Repeat([]byte{0xff}, 65_536), RowIDs: []int{600, 601}},
				IndexEntry{Key: []byte{0xff, 0xff}, RowIDs: []int{602}},
				IndexEntry{Key: []byte{}, RowIDs: []int{}},
			)
			cloned := copyIndex.copy(original)
			if cloned.fast != nil || len(cloned.Entries) != len(original.Entries) {
				t.Fatal("copy changed the cold representation")
			}
			for i, entry := range cloned.Entries {
				source := original.Entries[i]
				if !bytes.Equal(entry.Key, source.Key) || !slices.Equal(entry.RowIDs, source.RowIDs) {
					t.Fatalf("copy changed entry %d", i)
				}
			}
			if empty := cloned.Entries[len(cloned.Entries)-1]; empty.Key != nil || empty.RowIDs != nil {
				t.Fatal("empty entry was not normalized to nil slices")
			}
			cloned.Entries[0].Key[0] ^= 0xff
			cloned.Entries[0].RowIDs[0] = -1
			if original.Entries[0].Key[0] == cloned.Entries[0].Key[0] || original.Entries[0].RowIDs[0] == -1 {
				t.Fatal("copy shares mutable data with its source")
			}
			original.Entries[1].Key[0] ^= 0xff
			original.Entries[1].RowIDs[0] = -2
			if original.Entries[1].Key[0] == cloned.Entries[1].Key[0] || cloned.Entries[1].RowIDs[0] == -2 {
				t.Fatal("source shares mutable data with its copy")
			}
			grownKey := append(cloned.Entries[2].Key, 0xff)
			grownPostings := append(cloned.Entries[2].RowIDs, -3)
			neighbor := cloned.Entries[3]
			if !bytes.Equal(grownKey[:len(grownKey)-1], original.Entries[2].Key) ||
				!slices.Equal(grownPostings[:len(grownPostings)-1], original.Entries[2].RowIDs) ||
				!bytes.Equal(neighbor.Key, original.Entries[3].Key) || !slices.Equal(neighbor.RowIDs, original.Entries[3].RowIDs) {
				t.Fatal("growing one copied entry modified another")
			}
		})
	}
}

func TestColdIndexHydrationOwnsAndNormalizesPostings(t *testing.T) {
	for _, mode := range []struct {
		name        string
		disordered  bool
		forMutation bool
	}{
		{name: "sorted"},
		{name: "disordered read", disordered: true},
		{name: "disordered write", disordered: true, forMutation: true},
	} {
		t.Run(mode.name, func(t *testing.T) {
			entries := []IndexEntry{
				{Key: []byte("unused")},
				{Key: []byte("a"), RowIDs: []int{3, 1, 3}},
				{Key: []byte("d"), RowIDs: []int{5}},
			}
			if mode.disordered {
				entries = append(entries,
					IndexEntry{Key: []byte("a"), RowIDs: []int{4, 3}},
					IndexEntry{Key: []byte("c"), RowIDs: []int{6, 2}},
				)
			}
			reference := NewSkipList()
			for _, entry := range entries {
				for _, rowID := range entry.RowIDs {
					reference.Insert(entry.Key, rowID)
				}
			}
			idx := &SecondaryIndex{Entries: entries}
			var hydrated *SkipList
			if mode.forMutation {
				hydrated = idx.hydrateForWrite()
			} else {
				hydrated = idx.hydrate()
			}
			if hydrated.mutations != reference.mutations {
				t.Fatalf("mutation count = %d, want %d", hydrated.mutations, reference.mutations)
			}
			entries[1].Key[0] = 'z'
			entries[1].RowIDs[0] = 99
			if got, want := hydrated.All(), reference.All(); !reflect.DeepEqual(got, want) {
				t.Fatalf("hydrated entries = %v, want %v", got, want)
			}
			if !hydrated.Remove([]byte("a"), 1) || !reference.Remove([]byte("a"), 1) {
				t.Fatal("remove failed for hydrated posting")
			}
			hydrated.Insert([]byte("b"), 7)
			reference.Insert([]byte("b"), 7)
			if got, want := hydrated.All(), reference.All(); !reflect.DeepEqual(got, want) {
				t.Fatalf("entries after mutation = %v, want %v", got, want)
			}
		})
	}
}

func BenchmarkColdIndexPoint(b *testing.B) {
	persisted := coldIndex(b, 20000)
	key := CanonicalIndexKey([]any{"k00010000"})
	for _, hydrate := range []bool{true, false} {
		b.Run(fmt.Sprint(hydrate), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				idx := &SecondaryIndex{Entries: persisted.Entries}
				var rows []int
				if hydrate {
					rows, _ = idx.hydrate().Get(key)
				} else {
					rows = idx.lookup(key)
				}
				if len(rows) != 1 || rows[0] != 10000 {
					b.Fatal(rows)
				}
			}
		})
	}
}
