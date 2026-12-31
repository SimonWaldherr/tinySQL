package mbfile

import (
	"bytes"
	"errors"
	"testing"
)

func TestBorrowedOverflowReuse(t *testing.T) {
	const size = 512
	f := file{size: size, pages: 2, cache: []page{{id: 2, data: make([]byte, size)}}, recordBuf: []byte{}}
	first, err := f.overflow(t.Context(), []byte{1}, 2, 509)
	if err != nil {
		t.Fatal(err)
	}
	next, err := f.overflow(t.Context(), []byte{2}, 2, 508)
	if err != nil || len(next) != 508 || next[0] != 2 || &first[0] != &next[0] {
		t.Fatalf("overflow scratch was not reused: %v", err)
	}
	// A single outlier must not increase retained scratch for the scan.
	if _, err := f.overflow(t.Context(), nil, 3, (1<<20)+1); !errors.Is(err, errCorrupt) {
		t.Fatalf("invalid chain: %v", err)
	}
	if cap(f.recordBuf) > 1<<20 {
		t.Fatalf("retained %d bytes", cap(f.recordBuf))
	}
}

func TestBorrowedScanStop(t *testing.T) {
	ctx := t.Context()
	db, err := OpenDatabase(ctx, "testdata/flat.mbtiles")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	stop := errors.New("stop")
	err = ScanTilesBorrowed(ctx, db, []int{0}, func(z, x, y int, data []byte) error {
		if z != 0 || x != 0 || y != 0 || !bytes.Equal(data, []byte{255}) {
			t.Fatalf("unexpected tile %d/%d/%d: %x", z, x, y, data)
		}
		return stop
	})
	if !errors.Is(err, stop) {
		t.Fatalf("callback error: %v", err)
	}
}
