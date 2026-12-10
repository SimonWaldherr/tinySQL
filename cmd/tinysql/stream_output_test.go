package main

import (
	"io"
	"slices"
	"testing"

	tsql "github.com/SimonWaldherr/tinySQL"
)

type listRowWrites []string

func (w *listRowWrites) Write(p []byte) (int, error) {
	*w = append(*w, string(p))
	return len(p), nil
}

func TestListOutputWritesCompleteRows(t *testing.T) {
	db := setupTestDB(t)
	t.Cleanup(func() { _ = db.Close() })
	const query = "SELECT id AS ID, name, email FROM users"
	cfg := &Config{Tenant: "default", Mode: ModeList, NullValue: "NULL", Header: true}
	want := []string{"1|Alice|alice@test.com\n", "2|Bob|NULL\n"}

	var streamed listRowWrites
	if _, err := execute(t.Context(), db, cfg, query, &streamed); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(streamed, want) {
		t.Fatalf("streamed writes = %q, want %q", streamed, want)
	}

	result, err := tsql.ExecSQL(t.Context(), db, cfg.Tenant, query)
	if err != nil {
		t.Fatal(err)
	}
	var materialized listRowWrites
	if err := (&ListPrinter{}).Print(&materialized, result, cfg); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(materialized, want) {
		t.Fatalf("materialized writes = %q, want %q", materialized, want)
	}
}

type truncatedListWriter struct{}

func (truncatedListWriter) Write(p []byte) (int, error) { return len(p) - 1, nil }

func TestStreamedListOutputReportsShortWrite(t *testing.T) {
	db := setupTestDB(t)
	t.Cleanup(func() { _ = db.Close() })
	cfg := &Config{Tenant: "default", Mode: ModeList}
	_, err := execute(t.Context(), db, cfg, "SELECT id FROM users", truncatedListWriter{})
	if err != io.ErrShortWrite {
		t.Fatalf("write = %v, want %v", err, io.ErrShortWrite)
	}
}
