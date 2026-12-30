package engine

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

// openReadOnlyPagedStreamDB creates a serving artifact deliberately larger
// than a cursor batch, then reopens it read-only. The reopen is important:
// streaming from a mutable paged artifact would not have a stable root across
// batches, so lazy cursor execution is intentionally limited to this mode.
func openReadOnlyPagedStreamDB(t *testing.T, rows int) *storage.DB {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "paged-stream")
	builder, err := storage.OpenDB(storage.StorageConfig{
		Mode:           storage.ModePagedIndex,
		Path:           dir,
		MaxMemoryBytes: 2 * 1024 * 1024,
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, sql := range []string{
		`CREATE TABLE paged_stream_rows (id INT, name TEXT)`,
		`CREATE INDEX idx_paged_stream_rows_id ON paged_stream_rows(id)`,
		`CREATE UNIQUE INDEX idx_paged_stream_rows_name_id ON paged_stream_rows(name, id)`,
	} {
		if _, err := Execute(context.Background(), builder, "default", mustParsePagedSQL(t, sql)); err != nil {
			_ = builder.Close()
			t.Fatalf("build %q: %v", sql, err)
		}
	}
	table, err := builder.Get("default", "paged_stream_rows")
	if err != nil {
		_ = builder.Close()
		t.Fatal(err)
	}
	table.Rows = make([][]any, rows)
	for i := range table.Rows {
		table.Rows[i] = []any{i, "row"}
	}
	table.Version++
	if err := table.RebuildSecondaryIndexes(); err != nil {
		_ = builder.Close()
		t.Fatal(err)
	}
	if err := builder.Sync(); err != nil {
		_ = builder.Close()
		t.Fatal(err)
	}
	if err := builder.Close(); err != nil {
		t.Fatal(err)
	}

	reader, err := storage.OpenDB(storage.StorageConfig{
		Mode:           storage.ModePagedIndex,
		Path:           dir,
		ReadOnly:       true,
		MaxMemoryBytes: 32 * 1024,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = reader.Close() })
	return reader
}

func TestExecuteStreamPagedTableFirstRowDoesNotMaterialize(t *testing.T) {
	db := openReadOnlyPagedStreamDB(t, 256)
	stream, err := ExecuteStreamWithOptions(context.Background(), db, "default", mustParsePagedSQL(t, `SELECT id FROM paged_stream_rows`), StreamOptions{Buffer: 0})
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()

	if stats := stream.Stats(); stats.Materialized {
		t.Fatalf("paged simple select was materialized: %#v", stats)
	}
	if stats := db.BackendStats(); stats.LoadCount != 0 {
		t.Fatalf("stream setup called LoadTable %d times", stats.LoadCount)
	}
	select {
	case <-stream.Done():
		t.Fatal("paged stream completed before its consumer accepted the first row")
	default:
	}
	if !stream.Next() {
		t.Fatalf("first paged row: %v", stream.Err())
	}
	if got := expectAsInt(t, stream.Row()["id"]); got != 0 {
		t.Fatalf("first paged id = %d, want 0", got)
	}
	if stats := db.BackendStats(); stats.LoadCount != 0 {
		t.Fatalf("first paged row fell back to full LoadTable (%d loads)", stats.LoadCount)
	}
}

func TestExecuteStreamPagedIndexRangeFirstRowDoesNotMaterialize(t *testing.T) {
	db := openReadOnlyPagedStreamDB(t, 256)
	stmt := mustParsePagedSQL(t, `SELECT id FROM paged_stream_rows WHERE id >= 64 AND id < 96`)
	selectStmt, ok := stmt.(*Select)
	if !ok {
		t.Fatalf("parsed %T, want *Select", stmt)
	}

	// Inspect the private plan in addition to the observable no-LoadTable
	// assertion below. This makes a regression from a range cursor to a table
	// cursor visible even when a small test table happens to fit in cache.
	db.LockContentForRead()
	var plan simpleSelectPlan
	handled, err := buildStreamingSimpleSelectPlanInto(&plan, ExecEnv{
		ctx:           context.Background(),
		tenant:        "default",
		db:            db,
		now:           time.Now(),
		subqueryCache: newSubqueryResultCache(),
	}, selectStmt)
	db.UnlockContentForRead()
	if err != nil {
		t.Fatal(err)
	}
	if !handled || plan.pagedSource == nil || plan.pagedSource.indexName != "idx_paged_stream_rows_id" || plan.scanType != "PAGED INDEX RANGE SCAN" {
		t.Fatalf("range stream plan = %#v", plan)
	}

	stream, err := ExecuteStreamWithOptions(context.Background(), db, "default", stmt, StreamOptions{Buffer: 0})
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	if !stream.Next() {
		t.Fatalf("first paged range row: %v", stream.Err())
	}
	if got := expectAsInt(t, stream.Row()["id"]); got != 64 {
		t.Fatalf("first paged range id = %d, want 64", got)
	}
	if stats := db.BackendStats(); stats.LoadCount != 0 {
		t.Fatalf("paged range fell back to full LoadTable (%d loads)", stats.LoadCount)
	}

	count := 1
	for stream.Next() {
		count++
	}
	if err := stream.Err(); err != nil {
		t.Fatal(err)
	}
	if count != 32 {
		t.Fatalf("paged range returned %d rows, want 32", count)
	}
}

func TestExecuteStreamPagedUniqueKeyWithNoBuffer(t *testing.T) {
	db := openReadOnlyPagedStreamDB(t, 128)
	stmt := mustParsePagedSQL(t, `SELECT id FROM paged_stream_rows WHERE name = 'row' AND id = 64`)
	stream, err := ExecuteStreamWithOptions(t.Context(), db, "default", stmt, StreamOptions{Buffer: 0})
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	if !stream.Next() || expectAsInt(t, stream.Row()["id"]) != 64 {
		t.Fatalf("expected row 64, got %v (err %v)", stream.Row(), stream.Err())
	}
	if stream.Next() || stream.Err() != nil {
		t.Fatalf("expected EOF, got %v (err %v)", stream.Row(), stream.Err())
	}
	if stats := stream.Stats(); stats.RowsScanned != 1 || stats.BufferCapacity != 0 || stats.Materialized {
		t.Fatalf("expected an unbuffered point seek, got %+v", stats)
	}
}

func TestPagedScalarRespectsFilterAndBounds(t *testing.T) {
	db := openReadOnlyPagedStreamDB(t, 128)
	const query = "SELECT id AS item FROM paged_stream_rows WHERE name = 'row' AND id = "
	for _, tc := range []struct {
		predicate string
		wantRow   bool
	}{
		{"64 AND id > 10", true},
		{"64 AND id > 100", false},
		{"64 LIMIT 0", false},
		{"64 LIMIT 1 OFFSET 1", false},
		{"200", false},
	} {
		t.Run(tc.predicate, func(t *testing.T) {
			stmt := SelectForStreaming(mustParsePagedSQL(t, query+tc.predicate))
			stream, row, err := stmt.ExecuteOrRow(t.Context(), db, "default")
			if err != nil || row.Err != nil {
				t.Fatalf("query failed: %v, row error: %v", err, row.Err)
			}
			if stream != nil {
				stream.Close()
				t.Fatal("expected synchronous unique lookup")
			}
			defer row.ReleaseRow()
			value, present, _ := row.ScalarValue()
			if row.Row != nil || present != tc.wantRow || row.OwnsScalar != present {
				t.Fatalf("unexpected result %+v", row)
			}
			if present && expectAsInt(t, value) != 64 {
				t.Fatalf("got %v, want 64", value)
			}
		})
	}
}

func TestPagedUniqueStreamProjection(t *testing.T) {
	const size = 512 << 10
	db, _ := pagedScanFixture(t, 4, size)
	// The output and residual predicate both need fields after the large BLOB.
	stmt := mustParse("SELECT id, score*2 AS points, tag FROM features WHERE id=3 AND tile=1 AND name='land'")
	stream, err := ExecuteStream(t.Context(), db, "default", stmt)
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	if !stream.Next() {
		t.Fatalf("missing projected row: %v", stream.Err())
	}
	row := stream.Row()
	if expectAsInt(t, row["id"]) != 3 || expectAsInt(t, row["points"]) != 2 || row["tag"].([]byte)[0] != 1 {
		t.Fatalf("unexpected row: %v", row)
	}
	if stream.Next() || stream.Err() != nil || stream.Stats().RowsScanned != 1 {
		t.Fatalf("expected one point read: %+v, %v", stream.Stats(), stream.Err())
	}

	for _, tc := range []struct {
		query string
		size  int
	}{
		{"SELECT tag FROM features WHERE id=3 AND tile=0", 0},
		{"SELECT tag FROM features WHERE id=3 AND tile=1", 1},
		{"SELECT tag FROM features WHERE id=3 LIMIT 1 OFFSET 1", 0},
		{"SELECT payload FROM features WHERE id=3", size},
	} {
		stream, result, err := SelectForStreaming(mustParse(tc.query)).ExecuteOrRow(t.Context(), db, "default")
		if stream != nil {
			stream.Close()
			t.Fatalf("%s: expected synchronous lookup", tc.query)
		}
		value, found, _ := result.ScalarValue()
		if err != nil || result.Err != nil || found != (tc.size != 0) {
			t.Fatalf("%s: found=%v err=%v row error=%v", tc.query, found, err, result.Err)
		}
		if found && (!result.OwnsScalar || len(value.([]byte)) != tc.size || value.([]byte)[0] != 1) {
			t.Fatalf("%s: missing owned BLOB", tc.query)
		}
		result.ReleaseRow()
	}
	if stats := db.BackendStats(); stats.LoadCount != 0 || stats.PinnedPages != 0 {
		t.Fatalf("unexpected table load or pin: %+v", stats)
	}
}

func TestExecuteStreamPagedCancellationStopsBlockedConsumer(t *testing.T) {
	db := openReadOnlyPagedStreamDB(t, 256)
	ctx, cancel := context.WithCancel(context.Background())
	stream, err := ExecuteStreamWithOptions(ctx, db, "default", mustParsePagedSQL(t, `SELECT id FROM paged_stream_rows`), StreamOptions{Buffer: 0})
	if err != nil {
		t.Fatal(err)
	}
	cancel()

	select {
	case <-stream.Done():
	case <-time.After(time.Second):
		t.Fatal("cancelled paged stream did not stop promptly")
	}
	if !errors.Is(stream.Err(), context.Canceled) {
		t.Fatalf("stream error = %v, want context.Canceled", stream.Err())
	}
	if stats := db.BackendStats(); stats.PinnedPages != 0 || stats.TransientFrames != 0 {
		t.Fatalf("cancelled paged stream retained pager state: %#v", stats)
	}
}
