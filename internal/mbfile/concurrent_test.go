package mbfile

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"
)

func TestConcurrentTiles(t *testing.T) {
	for _, name := range []string{"flat", "normalized"} {
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			r, err := Open(ctx, "testdata/"+name+".mbtiles")
			if err != nil {
				t.Fatal(err)
			}
			defer r.Close()
			// Force coordinate, image and overflow pages to collide, even on
			// these small fixtures. Compare against a sequential reference scan.
			want := make(map[[2]int][]byte)
			err = ScanTiles(ctx, r.db, []int{4}, func(_, x, y int, data []byte) error {
				want[[2]int{x, y}] = data
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}
			r.db.f.cache = make(pageCache, 1)
			var group sync.WaitGroup
			for i := range 8 {
				group.Go(func() {
					if i < 2 {
						scan := ScanTiles
						if i == 1 {
							scan = ScanTilesBorrowed
						}
						count := 0
						err := scan(ctx, r.db, []int{4}, func(_, x, y int, data []byte) error {
							if !bytes.Equal(data, want[[2]int{x, y}]) {
								return fmt.Errorf("wrong scan payload at %d/%d", x, y)
							}
							count++
							return nil
						})
						if err != nil || count != len(want) {
							t.Errorf("scan returned %d rows: %v", count, err)
						}
						return
					}
					for k, expected := range want {
						data, ok, err := r.LookupTile(ctx, 4, k[0], k[1])
						if err != nil || !ok || !bytes.Equal(data, expected) {
							t.Errorf("lookup %v: found=%v err=%v", k, ok, err)
							return
						}
						data[0] ^= 255 // results are owned even on cache hits
					}
					if _, ok, err := r.LookupTile(ctx, 5, 0, 0); ok || err != nil {
						t.Errorf("miss: %v %v", ok, err)
					}
				})
			}
			group.Wait()
		})
	}
}

// Pause the first read at a context check while it holds a read lock.
type pausedContext struct {
	context.Context
	once            sync.Once
	entered, resume chan struct{}
}

func (c *pausedContext) Err() error {
	c.once.Do(func() { close(c.entered); <-c.resume })
	return c.Context.Err()
}

func TestLookupOverlapAndClose(t *testing.T) {
	ctx := t.Context()
	r, err := Open(ctx, "testdata/flat.mbtiles")
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	paused := &pausedContext{Context: ctx, entered: make(chan struct{}), resume: make(chan struct{})}
	var group sync.WaitGroup
	group.Go(func() {
		data, ok, err := r.LookupTile(paused, 4, 9, 9)
		if err != nil || !ok || len(data) != 4609 {
			t.Errorf("paused lookup: %d bytes, %v", len(data), err)
		}
	})
	<-paused.entered
	done := make(chan struct{})
	group.Go(func() {
		defer close(done)
		if format, ok, err := r.Metadata(ctx, "format"); err != nil || !ok || format != "png" {
			t.Errorf("metadata: %q, %v", format, err)
		}
		if data, ok, err := r.LookupTile(ctx, 4, 0, 0); err != nil || !ok || string(data) != "0000" {
			t.Errorf("second lookup: %q, %v", data, err)
		}
		canceled, cancel := context.WithCancel(ctx)
		cancel()
		if _, _, err := r.LookupTile(canceled, 4, 0, 0); !errors.Is(err, context.Canceled) {
			t.Errorf("canceled lookup: %v", err)
		}
	})
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Error("a paused read blocked unrelated lookups")
	}
	group.Go(func() {
		if err := r.Close(); err != nil {
			t.Error(err)
		}
	})
	close(paused.resume)
	group.Wait()
	if _, _, err := r.LookupTile(ctx, 4, 0, 0); !errors.Is(err, os.ErrClosed) {
		t.Errorf("lookup after close: %v", err)
	}
	if _, _, err := r.Metadata(ctx, "format"); !errors.Is(err, os.ErrClosed) {
		t.Errorf("metadata after close: %v", err)
	}
}
