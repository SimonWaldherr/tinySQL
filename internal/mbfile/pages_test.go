package mbfile

import (
	"errors"
	"testing"
)

func singlePageCache(id uint32, data []byte) pageCache {
	cache := make(pageCache, 1)
	cache[0].current.Store(&page{id, data})
	return cache
}

func TestBrokenPages(t *testing.T) {
	for _, tag := range []byte{2, 10, 5, 13} {
		p := make([]byte, 512)
		p[0] = tag
		be.PutUint16(p[3:], 1)
		be.PutUint32(p[8:], 2)
		be.PutUint16(p[12:], 511)
		f := file{size: 512, pages: 2, cache: singlePageCache(2, p)}
		if _, _, err := f.find(t.Context(), 2, tag == 2 || tag == 10, make(record, 2), 0, integer(1)); !errors.Is(err, errCorrupt) {
			t.Fatalf("tag=%d: %v", tag, err)
		}
	}
}

func TestOverflowCycle(t *testing.T) {
	b := make([]byte, 512)
	be.PutUint32(b, 2)
	f := file{size: 512, pages: 2, cache: singlePageCache(2, b)}
	local := make([]byte, 43)
	be.PutUint32(local[39:], 2)
	if _, err := f.overflow(t.Context(), local[:39], 2, 1010); !errors.Is(err, errCorrupt) {
		t.Fatal(err)
	}
}

func FuzzRecord(f *testing.F) {
	f.Add([]byte{3, 8, 14, 42})
	f.Add([]byte{2, 255})
	f.Fuzz(func(t *testing.T, b []byte) { _, _ = decode(b, make(record, 2), false, false) })
}

func TestPageAdmission(t *testing.T) {
	f, err := openFile("testdata/flat.mbtiles")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	f.cache = make(pageCache, 1)
	var scratch []byte
	get := func(id uint32) []byte {
		data, _, err := f.get(t.Context(), id, &scratch)
		if err != nil {
			t.Fatal(err)
		}
		return data
	}
	hot := get(1)
	cold := get(2)
	if &cold[0] != &scratch[0] || &get(1)[0] != &hot[0] {
		t.Fatal("one miss displaced the cached page")
	}
	promoted := get(2)
	if &promoted[0] == &scratch[0] || &get(2)[0] != &promoted[0] {
		t.Fatal("second miss did not publish an independent page")
	}
	get(3)
	if &get(2)[0] != &promoted[0] {
		t.Fatal("scratch reuse displaced the new page")
	}
}
