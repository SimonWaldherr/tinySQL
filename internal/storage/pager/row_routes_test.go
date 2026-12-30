package pager

import (
	"encoding/binary"
	"math"
	"path/filepath"
	"sync"
	"testing"
)

func TestRowBranchMatchesSearch(t *testing.T) {
	for _, tc := range []struct {
		name  string
		split int
		gap   int
		want  bool
	}{
		{"regular", 0, 200, true},
		{"fragmented", 0, 20, true},
		{"uneven", 55, 200, false},
		{"too many extents", 0, 5, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			buf := make([]byte, DefaultPageSize)
			InitBTreePage(buf, 5, false)
			bp := WrapBTreePage(buf)
			for i := 1; i <= 128; i++ {
				key := int64(7 * i)
				if i == tc.split {
					key++
				}
				if err := bp.InsertInternalEntry(InternalEntry{Key: RowKey(key), ChildID: PageID(100 + i + i/tc.gap)}); err != nil {
					t.Fatal(err)
				}
			}
			bp.SetRightChild(990)
			var r rowRoutes
			r.configure(bucketBytes + pointerBytes)
			r.remember(5, bp)
			for i := int64(-1); i <= 900; i++ {
				got, known := r.lookup(5, uint64(i))
				if !known || (got != InvalidPageID) != tc.want || (tc.want && got != bp.SearchInternal(RowKey(i))) {
					t.Fatalf("key %d: child %d, known %v", i, got, known)
				}
			}
			var group sync.WaitGroup
			for id := PageID(5); id < 18; id++ {
				group.Go(func() {
					for i := range 64 {
						r.remember(id, bp)
						child, _ := r.lookup(id, uint64(i))
						if child != InvalidPageID && child != bp.SearchInternal(RowKey(int64(i))) {
							t.Errorf("collision on branch %d", id)
						}
					}
				})
			}
			group.Wait()
		})
	}
}

func TestIntegerSequenceProof(t *testing.T) {
	encode := func(v int64) []byte {
		return binary.BigEndian.AppendUint64([]byte{IntegerIndexTag, 0, 0, 0, 8}, uint64(v)^1<<63)
	}
	idx := IndexInfo{Unique: true, Columns: []string{"x"}}
	idx.extendSequence(0, 2, [][]byte{encode(-1), encode(0)})
	idx.extendSequence(2, 1, [][]byte{encode(1)})
	if idx.SequenceStart == nil || *idx.SequenceStart != -1 || idx.IndexedRows != 3 {
		t.Fatalf("consecutive batches: %+v", idx)
	}
	for _, keys := range [][][]byte{nil, {nil}, {encode(3)}, {append(encode(2), 0)}} {
		copy := idx
		copy.extendSequence(3, 1, keys)
		if copy.SequenceStart != nil {
			t.Fatalf("retained invalid proof for %x", keys)
		}
	}
	idx.Entries = []IndexEntry{{encode(math.MaxInt64), []int{0}}, {encode(math.MinInt64), []int{1}}}
	idx.detectSequence(2)
	if idx.SequenceStart != nil {
		t.Fatal("accepted wrapping sequence")
	}
	idx.Entries = []IndexEntry{{encode(10), []int{1}}, {encode(11), []int{0}}}
	idx.detectSequence(2)
	if idx.SequenceStart != nil {
		t.Fatal("accepted reordered physical rows")
	}
}

func TestRowBranchBoundedRead(t *testing.T) {
	path := filepath.Join(t.TempDir(), "rows.db")
	writer, err := NewPageBackend(PageBackendConfig{Path: path, ArtifactBuild: true})
	if err != nil {
		t.Fatal(err)
	}
	defer writer.Close()
	td := &TableData{Name: "rows", Columns: []ColumnInfo{{Name: "id"}, {Name: "data"}}}
	payload := make([]byte, 1024)
	for i := range 560 {
		td.Rows = append(td.Rows, []any{int64(i), payload})
	}
	if err := writer.SaveTable("default", td); err != nil {
		t.Fatal(err)
	}
	entry, err := writer.TableEntry("default", td.Name)
	if err != nil {
		t.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	reader, err := NewPageBackend(PageBackendConfig{Path: path, ReadOnly: true, IOProfile: IOProfileSSD, MaxCachePages: 32, RowRouteBytes: 4096})
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	// Seven rows fit on each leaf. The first seek learns the branch,
	// the second one needs only the contiguous run of five leaves.
	for i, first := range []int{70, 280} {
		before := reader.Stats()
		scan := RowProjection{Root: entry.RootPageID, Width: 2, Columns: []bool{true, false}, HasUnique: true, FirstID: first, RowLimit: 32}
		n := 0
		err := reader.ScanProjectedRows(t.Context(), scan, func(id int, row []any) (bool, error) {
			if id != first+n || row[0] != int64(id) || row[1] != nil {
				t.Fatalf("row %d: id=%d values=%v", n, id, row)
			}
			n++
			return n < 32, nil
		})
		after := reader.Stats()
		if err != nil || n != 32 || after.PinnedPages != 0 {
			t.Fatalf("scan %d: %d rows, %d pins, %v", i, n, after.PinnedPages, err)
		}
		if i > 0 && (after.ReadCalls-before.ReadCalls != 1 || after.PageReads-before.PageReads != 5) {
			t.Fatalf("got %d reads for %d pages", after.ReadCalls-before.ReadCalls, after.PageReads-before.PageReads)
		}
	}
}

func TestRowBranchLazyBudget(t *testing.T) {
	const budget = 256 << 10
	var r rowRoutes
	r.configure(budget)
	before := r.bytes()
	if before <= 0 || before > budget/16 {
		t.Fatalf("initial directory %d bytes", before)
	}
	buf := make([]byte, DefaultPageSize)
	InitBTreePage(buf, 3, false)
	bp := WrapBTreePage(buf)
	r.remember(3, bp)
	if r.bytes() != before+bucketBytes {
		t.Fatal("first branch must allocate one bucket")
	}
	for id := PageID(1); id < 20000; id++ {
		r.remember(id, bp)
	}
	if size := r.bytes(); size <= before || size > budget {
		t.Fatalf("directory grew to %d bytes", size)
	}
}

func TestRowBranchRegularStrides(t *testing.T) {
	// Packed tables can allocate a new branch at almost exactly the same
	// page interval throughout an import. A mostly empty directory should
	// not evict large numbers of these branches.
	var r rowRoutes
	r.configure(256 << 10)
	for _, stride := range []PageID{205, 227, 451} {
		counts := make([]int, len(r.buckets))
		evicted := 0
		for i := range 640 {
			index := r.bucket(3 + PageID(i)*stride)
			counts[index]++
			if counts[index] > len(routeBucket{}) {
				evicted++
			}
		}
		if evicted > 32 {
			t.Errorf("stride %d: lost %d of 640 branches", stride, evicted)
		}
	}
}
