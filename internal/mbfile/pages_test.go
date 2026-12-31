package mbfile

import (
	"errors"
	"testing"
)

func TestBrokenPages(t *testing.T) {
	for _, tag := range []byte{2, 10, 5, 13} {
		p := make([]byte, 512)
		p[0] = tag
		be.PutUint16(p[3:], 1)
		be.PutUint32(p[8:], 2)
		be.PutUint16(p[12:], 511)
		f := file{size: 512, pages: 2, cache: []page{{id: 2, data: p}}}
		if _, _, err := f.find(t.Context(), 2, tag == 2 || tag == 10, make(record, 2), 0, integer(1)); !errors.Is(err, errCorrupt) {
			t.Fatalf("tag=%d: %v", tag, err)
		}
	}
}

func TestOverflowCycle(t *testing.T) {
	b := make([]byte, 512)
	be.PutUint32(b, 2)
	f := file{size: 512, pages: 2, cache: []page{{id: 2, data: b}}}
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
