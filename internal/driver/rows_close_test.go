package driver

import (
	"context"
	"database/sql/driver"
	"io"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/SimonWaldherr/tinySQL/internal/engine"
	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

func TestRowsCloseDetachesMaterializedResult(t *testing.T) {
	r := newResultRows(&engine.ResultSet{
		Cols: []string{"payload"},
		Rows: []engine.Row{{"payload": []byte{1}}, {"payload": []byte{2}}},
	})
	dest := make([]driver.Value, 1)
	if err := r.Next(dest); err != nil {
		t.Fatal(err)
	}
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	if r.rs.Load() != nil {
		t.Fatal("Close retained the materialized rows")
	}
	if cols := r.Columns(); len(cols) != 1 || cols[0] != "payload" {
		t.Fatalf("Close changed the column metadata: %v", cols)
	}
	if err := r.Next(dest); err != io.EOF {
		t.Fatalf("Next after Close = %v, want EOF", err)
	}
}

func TestRowsCloseDetachesColumnarResult(t *testing.T) {
	payload := []byte{1}
	r := newColumnarRows(&engine.ColumnarResultSet{
		Cols:     []string{"payload"},
		Values:   [][]any{{payload, []byte{2}}},
		RowCount: 2,
	})
	dest := make([]driver.Value, 1)
	if err := r.Next(dest); err != nil {
		t.Fatal(err)
	}
	dest[0].([]byte)[0] = 9
	if payload[0] != 1 {
		t.Fatal("Next exposed the source BLOB")
	}
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	if r.columnar.Load() != nil {
		t.Fatal("Close retained the columnar result")
	}
	if cols := r.Columns(); len(cols) != 1 || cols[0] != "payload" {
		t.Fatalf("Close changed the column metadata: %v", cols)
	}
	if err := r.Next(dest); err != io.EOF {
		t.Fatalf("Next after Close = %v, want EOF", err)
	}
}

func TestRowsCloseReleasesCallback(t *testing.T) {
	var calls int
	r := &rows{}
	r.onClose = func() {
		calls++
		if r.onClose != nil {
			t.Error("Close retained its callback during cleanup")
		}
	}
	for range 2 {
		if err := r.Close(); err != nil {
			t.Fatal(err)
		}
	}
	if calls != 1 || r.onClose != nil {
		t.Fatalf("cleanup calls = %d, retained callback = %v", calls, r.onClose != nil)
	}
}

func TestRowsCloseReleasesCallbackAfterPanic(t *testing.T) {
	var calls int
	r := &rows{}
	r.onClose = func() {
		calls++
		panic("cleanup failed")
	}
	func() {
		defer func() {
			if got := recover(); got != "cleanup failed" {
				t.Fatalf("cleanup panic = %v, want cleanup failed", got)
			}
		}()
		_ = r.Close()
		t.Fatal("Close swallowed the cleanup panic")
	}()
	if r.onClose != nil {
		t.Fatal("Close retained its callback after cleanup panicked")
	}
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	if calls != 1 {
		t.Fatalf("cleanup calls = %d, want 1", calls)
	}
}

func TestRowsCloseJoinsStreamBeforeCleanup(t *testing.T) {
	stream := rowsCloseTestStream(t, false, 0)
	select {
	case <-stream.Done():
		t.Fatal("unconsumed stream finished without a consumer")
	default:
	}
	r := newStreamRows(stream, func() {
		select {
		case <-stream.Done():
		default:
			t.Error("cleanup ran before the stream producer stopped")
		}
	})
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	if r.onClose != nil {
		t.Fatal("Close retained its callback")
	}
	if r.stream.Load() != nil {
		t.Fatal("Close retained the stream buffer")
	}
}

func TestRowsConcurrentClosePreservesStreamError(t *testing.T) {
	// This stream finishes with a projection error before Close starts. All
	// callers must see that same error after the single cleanup has run.
	stream := rowsCloseTestStream(t, true, engine.DefaultResultStreamBuffer)
	<-stream.Done()
	wantErr := stream.Err()
	if wantErr == nil {
		t.Fatal("malformed source row did not produce an error")
	}
	var calls atomic.Int32
	r := newStreamRows(stream, func() { calls.Add(1) })
	const closers = 32
	start := make(chan struct{})
	results := make(chan error, closers)
	var group sync.WaitGroup
	for range closers {
		group.Go(func() {
			<-start
			results <- r.Close()
		})
	}
	close(start)
	group.Wait()
	close(results)
	for err := range results {
		if err != wantErr {
			t.Fatalf("Close error = %v, want producer error %v", err, wantErr)
		}
	}
	if got := calls.Load(); got != 1 || r.onClose != nil {
		t.Fatalf("cleanup calls = %d, retained callback = %v", got, r.onClose != nil)
	}
	if err := r.Close(); err != wantErr {
		t.Fatalf("repeated Close error = %v, want %v", err, wantErr)
	}
}

func rowsCloseTestStream(t *testing.T, malformed bool, buffer int) *engine.ResultStream {
	t.Helper()
	db := storage.NewDB()
	t.Cleanup(func() { _ = db.Close() })
	table := storage.NewTable("close_rows", []storage.Column{{Name: "id", Type: storage.IntType}}, false)
	table.Rows = [][]any{{1}}
	if malformed {
		table.Rows = append(table.Rows, []any{})
	}
	if err := db.Put("default", table); err != nil {
		t.Fatal(err)
	}
	stmt, err := engine.NewParser(`SELECT id FROM close_rows`).ParseStatement()
	if err != nil {
		t.Fatal(err)
	}
	stream, err := engine.ExecuteStreamWithOptions(context.Background(), db, "default", stmt, engine.StreamOptions{Buffer: buffer})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = stream.Close() })
	return stream
}
