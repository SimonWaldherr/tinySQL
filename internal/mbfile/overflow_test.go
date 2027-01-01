package mbfile

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestOverflowWindow(t *testing.T) {
	const size = 512
	var chain []uint32
	for i := uint32(2); i < 142; i++ {
		chain = append(chain, i)
	}
	// Jump over an unrelated page, then resume a contiguous run.
	chain = append(chain, 143, 144, 145, 146)
	raw := make([]byte, 146*size)
	var want []byte
	for i, id := range chain {
		p := raw[(id-1)*size : id*size]
		if i+1 < len(chain) {
			be.PutUint32(p, chain[i+1])
		}
		for j := 4; j < size; j++ {
			p[j] = byte(id)
		}
		want = append(want, p[4:]...)
	}
	path := filepath.Join(t.TempDir(), "pages")
	if err := os.WriteFile(path, raw, 0600); err != nil {
		t.Fatal(err)
	}
	src, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer src.Close()
	f := file{pageSource: src, size: size, pages: 146, cache: make(pageCache, 32)}
	got := make([]byte, len(want)-11)
	if err := f.readOverflow(t.Context(), 2, got); err != nil || !bytes.Equal(got, want[:len(got)]) {
		t.Fatalf("fragmented chain: %v", err)
	}
	if cap(f.window) > overflowWindow {
		t.Fatal("unbounded buffer")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := f.readOverflow(ctx, 2, got); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	for _, n := range []int{size, len(want) + 1} {
		if err := f.readOverflow(t.Context(), 2, make([]byte, n)); !errors.Is(err, errCorrupt) {
			t.Fatalf("accepted chain for %d bytes: %v", n, err)
		}
	}
	if err := f.readOverflow(t.Context(), 147, got); !errors.Is(err, errCorrupt) {
		t.Fatal(err)
	}
}
