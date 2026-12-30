package pager

import (
	"bytes"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"testing"
)

func TestBTreeOrderedAppendsFillLeaves(t *testing.T) {
	const rows = 320
	p, err := OpenPager(PagerConfig{DBPath: filepath.Join(t.TempDir(), "ordered.pages"), PageSize: DefaultPageSize, MaxCachePages: 64})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	tx, err := p.BeginTx()
	if err != nil {
		t.Fatal(err)
	}
	bt, err := CreateBTree(p, tx)
	if err != nil {
		t.Fatal(err)
	}
	value := bytes.Repeat([]byte{81}, 1200)
	for i := 0; i < rows; i++ {
		if err := bt.Insert(tx, RowKey(int64(i)), value); err != nil {
			t.Fatal(err)
		}
	}
	if err := p.CommitTx(tx); err != nil {
		t.Fatal(err)
	}
	rowsPerLeaf := btreeRecordCapacity(p.pageSize) / leafRecordFootprint(LeafEntry{Key: RowKey(0), Value: value})
	wantLeaves := (rows + rowsPerLeaf - 1) / rowsPerLeaf
	if leaves, _ := countBTreePages(t, p, bt.Root()); leaves != wantLeaves {
		t.Fatalf("ordered inserts use %d leaves, want %d", leaves, wantLeaves)
	}
}

// TestBTreeLargeRecordsByteBalancedSplits is a regression for a real MBTiles
// artifact that failed while rebuilding a leaf after a count-balanced split.
// The mixed 1.4–2.5 KiB payloads deliberately straddle the inline/overflow
// boundary; small and large values ensure both representations take part.
func TestBTreeLargeRecordsByteBalancedSplits(t *testing.T) {
	const rows = 10_240
	for _, orderName := range []string{"sorted", "random"} {
		t.Run(orderName, func(t *testing.T) {
			dir := t.TempDir()
			path := filepath.Join(dir, "tiles.pages")
			p, err := OpenPager(PagerConfig{DBPath: path, PageSize: DefaultPageSize, MaxCachePages: 64})
			if err != nil {
				t.Fatal(err)
			}

			txID, err := p.BeginTx()
			if err != nil {
				t.Fatal(err)
			}
			bt, err := CreateBTree(p, txID)
			if err != nil {
				t.Fatal(err)
			}

			order := make([]int, rows)
			for i := range order {
				order[i] = i
			}
			if orderName == "random" {
				rand.New(rand.NewSource(26)).Shuffle(rows, func(i, j int) { order[i], order[j] = order[j], order[i] })
			}

			want := make(map[string][]byte, rows)
			for _, i := range order {
				key := []byte(fmt.Sprintf("tile/%08d", i))
				value := testTilePayload(i)
				want[string(key)] = value
				if err := bt.Insert(txID, key, value); err != nil {
					t.Fatalf("insert row %d: %v", i, err)
				}
			}
			root := bt.Root()
			if err := p.CommitTx(txID); err != nil {
				t.Fatal(err)
			}

			leaves, internals := countBTreePages(t, p, root)
			if leaves < 100 {
				t.Fatalf("expected many leaf splits, got %d leaves", leaves)
			}
			if internals < 3 {
				t.Fatalf("expected multiple internal splits, got %d internal pages", internals)
			}
			if err := p.Close(); err != nil {
				t.Fatal(err)
			}

			reader, err := OpenPager(PagerConfig{DBPath: path, PageSize: DefaultPageSize, MaxCachePages: 32, ReadOnly: true})
			if err != nil {
				t.Fatalf("read-only reopen: %v", err)
			}
			defer reader.Close()
			readTree := NewBTree(reader, root)
			seen := 0
			if err := readTree.ScanRange(nil, nil, func(key, value []byte) bool {
				expected, ok := want[string(key)]
				if !ok {
					t.Errorf("unexpected key %q", key)
					return false
				}
				if !bytes.Equal(value, expected) {
					t.Errorf("value mismatch for %q: got %d bytes, want %d", key, len(value), len(expected))
					return false
				}
				seen++
				return true
			}); err != nil {
				t.Fatal(err)
			}
			if seen != rows {
				t.Fatalf("scan returned %d rows, want %d", seen, rows)
			}

			for _, i := range []int{0, 1, 17, rows / 2, rows - 2, rows - 1} {
				key := []byte(fmt.Sprintf("tile/%08d", i))
				got, found, err := readTree.Get(key)
				if err != nil || !found {
					t.Fatalf("get %q: found=%v err=%v", key, found, err)
				}
				if !bytes.Equal(got, want[string(key)]) {
					t.Fatalf("get %q returned different bytes", key)
				}
			}
		})
	}
}

func TestBTreeOverflowDecisionUsesEncodedLeafRecordSize(t *testing.T) {
	p := newTestPager(t)
	txID, err := p.BeginTx()
	if err != nil {
		t.Fatal(err)
	}
	bt, err := CreateBTree(p, txID)
	if err != nil {
		t.Fatal(err)
	}

	// The value alone is below the preferred inline threshold. Together with
	// the long key, headers and slot entry it cannot fit an empty leaf, while
	// the overflow reference can. This used to fail with "btree page full".
	key := bytes.Repeat([]byte("k"), 6_700)
	value := bytes.Repeat([]byte("v"), 1_500)
	if err := bt.Insert(txID, key, value); err != nil {
		t.Fatalf("insert record that must overflow: %v", err)
	}
	if err := p.CommitTx(txID); err != nil {
		t.Fatal(err)
	}
	got, found, err := bt.Get(key)
	if err != nil || !found {
		t.Fatalf("get overflow record: found=%v err=%v", found, err)
	}
	if !bytes.Equal(got, value) {
		t.Fatal("overflow record did not round-trip")
	}
}

func TestBTreeGetReturnsCallerOwnedValues(t *testing.T) {
	p := newTestPager(t)
	txID, err := p.BeginTx()
	if err != nil {
		t.Fatal(err)
	}
	bt, err := CreateBTree(p, txID)
	if err != nil {
		t.Fatal(err)
	}
	values := map[string][]byte{
		"inline":   []byte("small value"),
		"overflow": bytes.Repeat([]byte{0xAB}, OverflowCapacity(DefaultPageSize)*3+17),
	}
	for key, value := range values {
		if err := bt.Insert(txID, []byte(key), value); err != nil {
			t.Fatalf("insert %s: %v", key, err)
		}
	}
	if err := p.CommitTx(txID); err != nil {
		t.Fatal(err)
	}
	for key, want := range values {
		present, err := bt.Contains([]byte(key))
		if err != nil || !present {
			t.Fatalf("contains %s: present=%v err=%v", key, present, err)
		}
		got, found, err := bt.Get([]byte(key))
		if err != nil || !found || !bytes.Equal(got, want) {
			t.Fatalf("first get %s: found=%v err=%v", key, found, err)
		}
		got[0] ^= 0xff
		again, found, err := bt.Get([]byte(key))
		if err != nil || !found || !bytes.Equal(again, want) {
			t.Fatalf("mutation escaped into %s storage: found=%v err=%v", key, found, err)
		}
	}
	if present, err := bt.Contains([]byte("missing")); err != nil || present {
		t.Fatalf("contains missing: present=%v err=%v", present, err)
	}
}

func coldOverflowFixture(tb testing.TB, valueSize int) (*BTree, []byte, []byte) {
	tb.Helper()
	dir := tb.TempDir()
	path := filepath.Join(dir, "overflow.pages")
	p, err := OpenPager(PagerConfig{DBPath: path, PageSize: DefaultPageSize, MaxCachePages: 64})
	if err != nil {
		tb.Fatal(err)
	}
	txID, err := p.BeginTx()
	if err != nil {
		tb.Fatal(err)
	}
	bt, err := CreateBTree(p, txID)
	if err != nil {
		tb.Fatal(err)
	}
	key := []byte("large-contiguous-value")
	capacity := OverflowCapacity(DefaultPageSize)
	value := make([]byte, valueSize)
	for index := range value {
		value[index] = byte(index * 31)
	}
	if err := bt.Insert(txID, key, value); err != nil {
		tb.Fatal(err)
	}
	root := bt.Root()
	if err := p.CommitTx(txID); err != nil {
		tb.Fatal(err)
	}
	if err := p.Close(); err != nil {
		tb.Fatal(err)
	}

	overflowPages := (len(value) + capacity - 1) / capacity
	reader, err := OpenPager(PagerConfig{
		DBPath:        path,
		PageSize:      DefaultPageSize,
		MaxCachePages: overflowPages + 8,
		ReadOnly:      true,
	})
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() { _ = reader.Close() })
	return NewBTree(reader, root), key, value
}

func TestBTreeColdContiguousOverflowLeavesTailUncached(t *testing.T) {
	capacity := OverflowCapacity(DefaultPageSize)
	readTree, key, value := coldOverflowFixture(t, capacity*140+137)
	reader := readTree.pager
	overflowPages := (len(value) + capacity - 1) / capacity
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	got, found, err := readTree.Get(key)
	runtime.ReadMemStats(&after)
	// Allow up to 128 KiB beyond the result for cache pages, two pages of
	// tail scratch, allocation rounding and the race detector's runtime.
	if allocated := after.TotalAlloc - before.TotalAlloc; allocated > uint64(len(value)+(128<<10)) {
		t.Fatalf("cold overflow allocated %d bytes for %d-byte value", allocated, len(value))
	}
	if err != nil || !found {
		t.Fatalf("cold get: found=%v err=%v", found, err)
	}
	if !bytes.Equal(got, value) {
		t.Fatal("cold get returned different bytes")
	}
	first := reader.CacheStats()
	if first.CachedPages >= overflowPages {
		t.Fatalf("cold contiguous tail filled cache: cached=%d overflow-pages=%d", first.CachedPages, overflowPages)
	}

	got, found, err = readTree.Get(key)
	if err != nil || !found {
		t.Fatalf("warm get: found=%v err=%v", found, err)
	}
	if !bytes.Equal(got, value) {
		t.Fatal("warm get returned different bytes")
	}
	second := reader.CacheStats()
	if second.CachedPages <= first.CachedPages {
		t.Fatalf("warm get did not use normal cache path: before=%d after=%d", first.CachedPages, second.CachedPages)
	}
}

func BenchmarkBTreeColdOverflowRead(b *testing.B) {
	for _, size := range []int{64 << 10, 1 << 20} {
		b.Run(fmt.Sprint(size), func(b *testing.B) {
			readTree, key, value := coldOverflowFixture(b, size)
			reader := readTree.pager
			headID := fixtureOverflowHead(b, readTree, key)
			b.ReportAllocs()
			for b.Loop() {
				got, found, err := readTree.Get(key)
				if err != nil || !found || len(got) != len(value) || got[len(got)-1] != value[len(value)-1] {
					b.Fatalf("cold get: found=%v err=%v returned=%d bytes", found, err, len(got))
				}
				// Retain the index leaf but force the overflow chain cold.
				reader.pool.mu.Lock()
				reader.pool.remove(headID)
				reader.pool.mu.Unlock()
			}
		})
	}
}

func fixtureOverflowHead(tb testing.TB, tree *BTree, key []byte) PageID {
	tb.Helper()
	leafID, buf, err := tree.findLeafPinned(key)
	if err != nil {
		tb.Fatal(err)
	}
	defer tree.pager.UnpinPage(leafID)
	leaf := WrapBTreePage(buf)
	pos, found := leaf.FindLeafEntry(key)
	if !found {
		tb.Fatal("missing fixture key")
	}
	_, overflow, headID, _ := leaf.leafValueAt(pos)
	if !overflow {
		tb.Fatal("fixture did not overflow")
	}
	return headID
}

func TestBTreeColdContiguousOverflowRejectsCorruptTail(t *testing.T) {
	readTree, key, _ := coldOverflowFixture(t, 64<<10)
	reader := readTree.pager
	head := fixtureOverflowHead(t, readTree, key)
	corruptID := head + 2
	path := reader.file.Name()
	if err := reader.Close(); err != nil {
		t.Fatal(err)
	}
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	off := int64(corruptID)*DefaultPageSize + overflowDataOff
	var changed [1]byte
	if _, err := f.ReadAt(changed[:], off); err != nil {
		t.Fatal(err)
	}
	changed[0] ^= 0xff
	if _, err := f.WriteAt(changed[:], off); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	p, err := OpenPager(PagerConfig{DBPath: path, ReadOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	tree := NewBTree(p, readTree.Root())
	got, _, err := tree.Get(key)
	if err == nil || !strings.Contains(err.Error(), fmt.Sprintf("CRC mismatch on page %d:", corruptID)) || got != nil {
		t.Fatalf("corrupted overflow lookup returned %d bytes, err=%v", len(got), err)
	}

	window := pageReadWindow{highest: head}
	if page, err := window.page(p, head+1); err != nil || len(page) != DefaultPageSize {
		t.Fatalf("read ahead of an intact page before a corrupt one: %d bytes, err=%v", len(page), err)
	}
	scratch := overflowReadScratch{readAhead: &window}
	found, err := tree.getValueWithScratch(key, &scratch, func([]byte, bool) error {
		t.Fatal("corrupted overflow reached the audit visitor")
		return nil
	})
	if found || err == nil || !strings.Contains(err.Error(), fmt.Sprintf("CRC mismatch on page %d:", corruptID)) {
		t.Fatalf("corrupted audit overflow lookup: found=%v err=%v", found, err)
	}
	if pins := p.CacheStats().PinnedPages; pins != 0 {
		t.Fatalf("failed audit left %d pages pinned", pins)
	}
}

func TestBTreeAuditReadAheadChecksEachLeaf(t *testing.T) {
	path := filepath.Join(t.TempDir(), "audit.pages")
	writer, err := OpenPager(PagerConfig{DBPath: path, ArtifactBuild: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = writer.Close() })
	builder := newOrderedTreeBuilder(writer, 0)
	const rows = 160
	payload := bytes.Repeat([]byte{123}, 900)
	for id := range rows {
		if err := builder.append(RowKey(int64(id)), payload); err != nil {
			t.Fatal(err)
		}
	}
	if err := builder.finish(); err != nil {
		t.Fatal(err)
	}
	root := builder.tree.Root()
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}

	reader, err := OpenPager(PagerConfig{DBPath: path, ReadOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = reader.Close() })
	tree := NewBTree(reader, root)
	scratch := overflowReadScratch{readAhead: new(pageReadWindow)}
	next := int64(0)
	if err := tree.scanRangeWithScratch(nil, nil, nil, &scratch, func(key, value []byte, owned bool) bool {
		if owned || !bytes.Equal(key, RowKey(next)) || !bytes.Equal(value, payload) {
			t.Errorf("unexpected borrowed row %d", next)
			return false
		}
		next++
		return true
	}); err != nil || next != rows {
		t.Fatalf("audit scan visited %d rows: %v", next, err)
	}
	first, buf, err := tree.findLeafPinned(nil)
	if err != nil {
		t.Fatal(err)
	}
	second := WrapBTreePage(buf).NextLeaf()
	reader.UnpinPage(first)
	if second <= first || reader.pageCached(second) {
		t.Fatalf("next leaf %d after %d was not served by read-ahead", second, first)
	}
	buf, err = reader.ReadPage(second)
	if err != nil {
		t.Fatal(err)
	}
	secondLeaf := WrapBTreePage(buf)
	secondKey := bytes.Clone(secondLeaf.leafKeyAt(0))
	third := secondLeaf.NextLeaf()
	reader.UnpinPage(second)
	if third <= second || third-second >= PageID(auditReadAheadBytes/DefaultPageSize) {
		t.Fatalf("leaves %d and %d do not share the first read-ahead window", second, third)
	}
	buf, err = reader.ReadPage(third)
	if err != nil {
		t.Fatal(err)
	}
	thirdKey := bytes.Clone(WrapBTreePage(buf).leafKeyAt(0))
	reader.UnpinPage(third)
	if err := reader.Close(); err != nil {
		t.Fatal(err)
	}

	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	offset := int64(third+1)*DefaultPageSize - 1
	changed := []byte{0}
	if _, err := f.ReadAt(changed, offset); err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	changed[0] ^= 0xff
	if _, err := f.WriteAt(changed, offset); err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	broken, err := OpenPager(PagerConfig{DBPath: path, ReadOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	defer broken.Close()
	tree = NewBTree(broken, root)
	// A damaged page in the same read-ahead group must not prevent a
	// caller from stopping on the previous, intact leaf.
	reachedSecond := false
	err = tree.scanRangeWithScratch(nil, nil, nil, &scratch, func(key, _ []byte, _ bool) bool {
		reachedSecond = bytes.Equal(key, secondKey)
		return !reachedSecond
	})
	if err != nil || !reachedSecond {
		t.Fatalf("scan stopping before corrupt leaf %d reached second leaf=%v, err=%v", third, reachedSecond, err)
	}
	err = tree.scanRangeWithScratch(nil, nil, nil, &scratch, func([]byte, []byte, bool) bool { return true })
	if err == nil || !strings.Contains(err.Error(), fmt.Sprintf("CRC mismatch on page %d:", third)) {
		t.Fatalf("audit of corrupt leaf %d returned %v", third, err)
	}
	if stats := broken.CacheStats(); stats.PinnedPages != 0 || stats.TransientFrames != 0 {
		t.Fatalf("failed audit left page pins: %+v", stats)
	}
	lookup := btreeLeafLookup{tree: *tree, readAhead: new(pageReadWindow)}
	defer lookup.close()
	for _, key := range [][]byte{RowKey(0), secondKey} {
		found, err := lookup.visitValue(key, nil, func(value []byte, owned bool) error {
			if owned || !bytes.Equal(value, payload) {
				return fmt.Errorf("unexpected borrowed value for %x", key)
			}
			return nil
		})
		if !found || err != nil {
			t.Fatalf("lookup %x: found=%v err=%v", key, found, err)
		}
	}
	if lookup.id != second || lookup.pinned || broken.pageCached(second) {
		t.Fatalf("lookup did not borrow leaf %d from read-ahead", second)
	}
	if _, _, err := lookup.seek(thirdKey); err == nil || !strings.Contains(err.Error(), fmt.Sprintf("CRC mismatch on page %d:", third)) {
		t.Fatalf("lookup of corrupt leaf %d returned %v", third, err)
	}
	if stats := broken.CacheStats(); stats.PinnedPages != 0 || stats.TransientFrames != 0 {
		t.Fatalf("failed lookup left page pins: %+v", stats)
	}
}

func testTilePayload(i int) []byte {
	var size int
	switch i % 8 {
	case 0:
		size = 48 // small payload
	case 7:
		size = 9_000 + i%997 // large, always overflow
	default:
		size = 1_400 + (i*113)%1_101 // 1,400 through 2,500 bytes
	}
	payload := make([]byte, size)
	for j := range payload {
		payload[j] = byte(i*31 + j*17)
	}
	return payload
}

func countBTreePages(t *testing.T, p *Pager, root PageID) (leaves, internals int) {
	t.Helper()
	visited := make(map[PageID]struct{})
	var walk func(PageID)
	walk = func(pid PageID) {
		if _, ok := visited[pid]; ok {
			t.Fatalf("B+Tree references page %d more than once", pid)
		}
		visited[pid] = struct{}{}
		buf, err := p.ReadPage(pid)
		if err != nil {
			t.Fatal(err)
		}
		bp := WrapBTreePage(buf)
		if bp.IsLeaf() {
			leaves++
			p.UnpinPage(pid)
			return
		}
		internals++
		children := make([]PageID, 0, bp.slotCount()+1)
		for i := 0; i < bp.slotCount(); i++ {
			children = append(children, bp.GetInternalEntry(i).ChildID)
		}
		children = append(children, bp.RightChild())
		p.UnpinPage(pid)
		for _, child := range children {
			walk(child)
		}
	}
	walk(root)
	return leaves, internals
}

func TestLeafSplitIndexBalancesEncodedBytes(t *testing.T) {
	bt := &BTree{pager: &Pager{pageSize: DefaultPageSize}}
	entries := []LeafEntry{
		{Key: []byte("a"), Value: make([]byte, 180)},
		{Key: []byte("b"), Value: make([]byte, 180)},
		{Key: []byte("c"), Value: make([]byte, 2_000)},
		{Key: []byte("d"), Value: make([]byte, 180)},
		{Key: []byte("e"), Value: make([]byte, 1_700)},
	}
	idx, err := bt.leafSplitIndex(entries)
	if err != nil {
		t.Fatal(err)
	}
	if idx == len(entries)/2 {
		t.Fatalf("split stayed count-balanced at %d", idx)
	}

	left := 0
	for _, entry := range entries[:idx] {
		left += leafRecordFootprint(entry)
	}
	right := 0
	for _, entry := range entries[idx:] {
		right += leafRecordFootprint(entry)
	}
	if left > btreeRecordCapacity(DefaultPageSize) || right > btreeRecordCapacity(DefaultPageSize) {
		t.Fatalf("invalid byte split: left=%d right=%d", left, right)
	}
	keys := make([]string, len(entries))
	for i, entry := range entries {
		keys[i] = string(entry.Key)
	}
	if !sort.StringsAreSorted(keys) {
		t.Fatal("test entries must stay sorted")
	}
}

func TestInternalSplitIndexBalancesEncodedBytes(t *testing.T) {
	bt := &BTree{pager: &Pager{pageSize: DefaultPageSize}}
	entries := []InternalEntry{
		{ChildID: 1, Key: bytes.Repeat([]byte("a"), 100)},
		{ChildID: 2, Key: bytes.Repeat([]byte("b"), 100)},
		{ChildID: 3, Key: bytes.Repeat([]byte("c"), 3_000)},
		{ChildID: 4, Key: bytes.Repeat([]byte("d"), 100)},
		{ChildID: 5, Key: bytes.Repeat([]byte("e"), 2_500)},
	}
	mid, err := bt.internalSplitIndex(entries)
	if err != nil {
		t.Fatal(err)
	}
	if mid == len(entries)/2 {
		t.Fatalf("internal split stayed count-balanced at %d", mid)
	}

	left, right := 0, 0
	for _, entry := range entries[:mid] {
		left += internalRecordFootprint(entry)
	}
	for _, entry := range entries[mid+1:] {
		right += internalRecordFootprint(entry)
	}
	if left > btreeRecordCapacity(DefaultPageSize) || right > btreeRecordCapacity(DefaultPageSize) {
		t.Fatalf("invalid internal byte split: left=%d right=%d", left, right)
	}
}

func TestBTreePointRunRead(t *testing.T) {
	tree, key, value := coldOverflowFixture(t, 64<<10)
	head := fixtureOverflowHead(t, tree, key)
	for i := 0; i < 2; i++ {
		got, found, err := tree.Get(key)
		if err != nil || !found || !bytes.Equal(got, value) {
			t.Fatalf("read %d: size=%d found=%v err=%v", i, len(got), found, err)
		}
		if !tree.pager.pageCached(head) || tree.pager.pageCached(head+1) != (i == 1) {
			t.Fatalf("unexpected overflow cache state after read %d", i)
		}
		got[0]++
	}
}

func TestPointRunShortReadFallsBackToHead(t *testing.T) {
	tree, key, _ := coldOverflowFixture(t, 16<<10)
	head := fixtureOverflowHead(t, tree, key)
	run := &overflowRunRead{count: pointRunBytes / tree.pager.pageSize}
	defer run.release()
	page, err := tree.pager.readPageWithRun(head, run)
	if err != nil {
		t.Fatal(err)
	}
	defer tree.pager.UnpinPage(head)
	if run.buf != nil || VerifyPageCRC(page) != nil {
		t.Fatal("expected a verified individual page after speculative EOF")
	}
}
