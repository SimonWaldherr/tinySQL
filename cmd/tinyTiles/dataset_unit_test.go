package tinytiles

import (
	"context"
	"errors"
	"runtime"
	"testing"
	"time"

	tiles "github.com/SimonWaldherr/tinySQL/tiles"
)

type memoryReader struct {
	tiles    map[tiles.Key][]byte
	closed   int
	closeErr error
}

func (r *memoryReader) Close() error {
	r.closed++
	return r.closeErr
}

func (r *memoryReader) Info() tiles.ArtifactInfo { return tiles.ArtifactInfo{} }

func (r *memoryReader) Metadata(context.Context, string) (string, bool, error) {
	return "", false, nil
}

func (r *memoryReader) Lookup(_ context.Context, key tiles.Key) (tiles.Tile, bool, error) {
	value, found := r.tiles[key]
	if !found {
		return tiles.Tile{}, false, nil
	}
	return tiles.Tile{Key: key, Data: append([]byte(nil), value...)}, true, nil
}

func (r *memoryReader) LookupFunc(ctx context.Context, key tiles.Key, fn func(tiles.Tile) error) (bool, error) {
	tile, found, err := r.Lookup(ctx, key)
	if err != nil || !found {
		return found, err
	}
	return true, fn(tile)
}

func (r *memoryReader) Scan(_ context.Context, tileRange tiles.Range, fn func(tiles.Tile) error) error {
	for key, value := range r.tiles {
		if key.Z == tileRange.Z && key.X >= tileRange.XMin && key.X <= tileRange.XMax && key.Y >= tileRange.YMin && key.Y <= tileRange.YMax {
			if err := fn(tiles.Tile{Key: key, Data: append([]byte(nil), value...)}); err != nil {
				return err
			}
		}
	}
	return nil
}

func datasetWithReaders(readers ...tiles.Reader) *Dataset {
	return &Dataset{idleReaders: readers, available: make(chan struct{}, 1), done: make(chan struct{})}
}

func TestDatasetXYZAdapterAndMetadataCopies(t *testing.T) {
	reader := &memoryReader{tiles: map[tiles.Key][]byte{{Z: 2, X: 1, Y: 2}: {1, 2, 3}}}
	dataset := datasetWithReaders(reader)
	dataset.metadata = map[string]string{"name": "fixture"}

	tile, found, err := dataset.LookupXYZ(t.Context(), 2, 1, 1)
	if err != nil || !found || tile.Key != (tiles.Key{Z: 2, X: 1, Y: 2}) {
		t.Fatalf("LookupXYZ = %#v, %v, %v", tile, found, err)
	}
	if found, err := dataset.HasTileTMS(t.Context(), tile.Key); err != nil || !found {
		t.Fatalf("HasTileTMS = %t, %v", found, err)
	}
	data, err := dataset.GetTileXYZ(2, 1, 1)
	if err != nil || string(data) != string([]byte{1, 2, 3}) {
		t.Fatalf("GetTileXYZ = %v, %v", data, err)
	}
	if _, err := dataset.GetTileXYZ(2, 1, 0); !errors.Is(err, ErrTileNotFound) {
		t.Fatalf("missing GetTileXYZ error = %v, want ErrTileNotFound", err)
	}
	metadata, err := dataset.Metadata()
	if err != nil || metadata["name"] != "fixture" {
		t.Fatalf("Metadata = %#v, %v", metadata, err)
	}
	metadata["name"] = "mutated"
	metadata, err = dataset.Metadata()
	if err != nil || metadata["name"] != "fixture" {
		t.Fatalf("Metadata mutation leaked: %#v, %v", metadata, err)
	}
	if got, err := XYZToTMSY(2, 1); err != nil || got != 2 {
		t.Fatalf("XYZToTMSY = %d, %v", got, err)
	}
	if got, err := TMSToXYZY(2, 2); err != nil || got != 1 {
		t.Fatalf("TMSToXYZY = %d, %v", got, err)
	}
	if err := dataset.Close(); err != nil {
		t.Fatal(err)
	}
	if _, _, err := dataset.LookupTMS(t.Context(), tiles.Key{Z: 2, X: 1, Y: 2}); !errors.Is(err, ErrClosed) {
		t.Fatalf("lookup after Close = %v, want ErrClosed", err)
	}
	if _, err := dataset.HasTileTMS(t.Context(), tile.Key); !errors.Is(err, ErrClosed) {
		t.Fatalf("presence check after Close = %v, want ErrClosed", err)
	}
}

func TestDatasetReusesMostRecentlyReturnedReader(t *testing.T) {
	first, second := &memoryReader{}, &memoryReader{}
	dataset := datasetWithReaders(first, second)
	ctx := t.Context()
	active, err := dataset.acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	other, err := dataset.acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if active == other {
		t.Fatal("concurrent requests borrowed the same reader")
	}
	dataset.release(other)
	dataset.release(active)
	for range 4 {
		reader, err := dataset.acquire(ctx)
		if err != nil || reader != active {
			t.Fatalf("expected the last returned reader, got %v, %v", reader, err)
		}
		dataset.release(reader)
	}
	if err := dataset.Close(); err != nil || first.closed != 1 || second.closed != 1 {
		t.Fatalf("close counts = %d and %d, err=%v", first.closed, second.closed, err)
	}
}

func TestDatasetCloseUnblocksWaitingLookup(t *testing.T) {
	reader := &memoryReader{closeErr: errors.New("failed to close reader")}
	dataset := datasetWithReaders(reader)
	borrowed, err := dataset.acquire(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, _, err := dataset.LookupTMS(ctx, tiles.Key{Z: 0, X: 0, Y: 0})
		done <- err
	}()
	closeDone := make(chan error, 1)
	go func() { closeDone <- dataset.Close() }()
	lookupErr := <-done
	dataset.release(borrowed)
	if err := <-closeDone; !errors.Is(err, reader.closeErr) || reader.closed != 1 {
		t.Fatalf("close returned %v after closing the active reader %d times", err, reader.closed)
	}
	if !errors.Is(lookupErr, ErrClosed) {
		t.Fatalf("waiting lookup error = %v, want ErrClosed", lookupErr)
	}
}

func TestDatasetWakesWaitersAfterReaderReturns(t *testing.T) {
	dataset := datasetWithReaders(&memoryReader{}, &memoryReader{})
	defer dataset.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	var active [2]tiles.Reader
	for i := range active {
		reader, err := dataset.acquire(ctx)
		if err != nil {
			for _, borrowed := range active[:i] {
				dataset.release(borrowed)
			}
			t.Fatal(err)
		}
		active[i] = reader
	}

	canceled, stopWaiting := context.WithCancel(ctx)
	defer stopWaiting()
	cancelledWait := make(chan error, 1)
	go func() {
		reader, err := dataset.acquire(canceled)
		if reader != nil {
			dataset.release(reader)
		}
		cancelledWait <- err
	}()
	returned := make(chan tiles.Reader, len(active))
	for range active {
		go func() {
			reader, _ := dataset.acquire(ctx)
			returned <- reader
		}()
	}
	for ctx.Err() == nil {
		dataset.mu.Lock()
		waiting := dataset.waiting
		dataset.mu.Unlock()
		if waiting == len(active)+1 {
			break
		}
		runtime.Gosched()
	}
	stopWaiting()
	err := <-cancelledWait
	for _, reader := range active {
		dataset.release(reader)
	}
	first, second := <-returned, <-returned
	dataset.release(first)
	dataset.release(second)
	if !errors.Is(err, context.Canceled) || first == nil || second == nil || first == second {
		t.Fatalf("canceled waiter error=%v, successful readers=%p and %p", err, first, second)
	}
}
