package engine

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

func TestPagedKeyLists(t *testing.T) {
	cfg := storage.StorageConfig{Mode: storage.ModePagedIndex, Path: t.TempDir(), MaxMemoryBytes: 2 << 20}
	builder, err := storage.OpenDB(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = builder.Close() })
	executeIndexSQL(t, builder, "CREATE VIRTUAL TABLE kv USING keyvalue")
	executeIndexSQL(t, builder, "CREATE VIRTUAL TABLE docs USING document")
	executeIndexSQL(t, builder, `INSERT INTO docs VALUES
		('z', '{"meta":{"name":"last"}}'),
		('a', '{"meta":{"name":"München"}}'),
		('b', '{"meta":{"name":"line\nbreak"}}'),
		('q', '{"missing":true}')`)
	table, err := builder.Get("default", "kv")
	if err != nil {
		t.Fatal(err)
	}
	const count = 97
	keys := make([]string, count)
	for i := range count {
		key := fmt.Sprintf("k%03d", count-1-i)
		keys[i] = "'" + key + "'"
		value := []byte(key)
		if i == 0 {
			value = bytes.Repeat(value, 18000)
		}
		table.Rows = append(table.Rows, []any{key, value})
	}
	table.Version++
	if err := table.RebuildSecondaryIndexes(); err != nil {
		t.Fatal(err)
	}
	if err := builder.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := builder.Close(); err != nil {
		t.Fatal(err)
	}

	for _, readOnly := range []bool{true, false} {
		t.Run(fmt.Sprintf("readOnly=%v", readOnly), func(t *testing.T) {
			cfg.ReadOnly = readOnly
			cfg.MaxMemoryBytes = 32 << 10
			db, err := storage.OpenDB(cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			env := ExecEnv{ctx: t.Context(), db: db, tenant: "default"}
			checkPagedKeyRebinding(t, env)
			checkPagedKeyPage(t, env)
			checkPagedDocumentFields(t, db)
			if readOnly {
				checkPagedKeyCancellation(t, db, keys)
			}
			if stats := db.BackendStats(); stats.LoadCount != 0 || stats.PinnedPages != 0 || stats.TransientFrames != 0 {
				t.Fatalf("unexpected paged table load or retained pages: %+v", stats)
			}
		})
	}
}

func checkPagedKeyRebinding(t *testing.T, env ExecEnv) {
	t.Helper()
	stmt := mustParse("SELECT k.key AS item, k.value AS v FROM kv k WHERE k.key IN ('k005','k096',NULL,'k005','missing')").(*Select)
	plan, ok, err := buildSimpleSelectPlan(env, stmt)
	if err != nil || !ok || plan.scanType != "PAGED INDEX MULTI SEEK" || len(plan.rows) != 2 || !plan.filterFullyCovered {
		t.Fatalf("plan: %+v, %v", plan, err)
	}
	for i := range plan.rows {
		clear(plan.rows[i][1].([]byte))
	}
	check := func(want ...string) {
		t.Helper()
		stream, err := ExecuteStreamWithOptions(t.Context(), env.db, env.tenant, stmt, StreamOptions{Buffer: 0})
		if err != nil {
			t.Fatal(err)
		}
		defer stream.Close()
		var got []string
		for stream.Next() {
			key := stream.Row()["item"].(string)
			v := stream.Row()["v"].([]byte)
			if !bytes.HasPrefix(v, []byte(key)) || key == "k096" && len(v) != 72000 {
				t.Fatalf("incorrect payload for %q, length %d", key, len(v))
			}
			got = append(got, key)
		}
		if !slices.Equal(got, want) || stream.Err() != nil {
			t.Fatalf("got %v, want %v, err %v", got, want, stream.Err())
		}
		if stats := stream.Stats(); stats.Materialized || stats.RowsScanned != uint64(len(want)) {
			t.Fatalf("unexpected stream work: %+v", stats)
		}
	}
	check("k096", "k005")
	items := stmt.Where.(*InExpr).Values
	for _, item := range items {
		lit := item.(*Literal)
		lit.Parameter = true
		lit.BindValue(nil, false)
	}
	check()
	items[1].(*Literal).BindValue("absent", false)
	check()
	items[0].(*Literal).BindValue("k042", false)
	check("k042")
}

func checkPagedKeyPage(t *testing.T, env ExecEnv) {
	t.Helper()
	page := mustParse("SELECT key AS item FROM kv WHERE key IN ('k002','k011','k011','k000','k077','k070','k074','k080','absent') ORDER BY item LIMIT 2 OFFSET 2").(*Select)
	plan, ok, err := buildSimpleSelectPlan(env, page)
	if err != nil || !ok || !plan.orderedIndexPage || len(plan.rows) != 2 || plan.rows[0][0] != "k011" || plan.rows[1][0] != "k070" {
		t.Fatalf("ordered key page: %+v, %v", plan, err)
	}
	for _, predicate := range []string{"key NOT IN ('a','b')", "key IN ('a',1)", "key IN ('a',value)", "key IN ('a','b') AND value IS NULL"} {
		s := mustParse("SELECT value FROM kv WHERE " + predicate).(*Select)
		list, err := planPagedKeyList(env, plan.table, s, plan.colIndex)
		if err != nil || list != nil {
			t.Fatalf("unexpected key list for %s: %v, %v", predicate, list, err)
		}
	}
}

func checkPagedDocumentFields(t *testing.T, db *storage.DB) {
	t.Helper()
	stmt := mustParse("SELECT JSON_EXTRACT(document, 'missing') AS field FROM docs WHERE id IN ('q','z') ORDER BY id").(*Select)
	path := stmt.Projs[0].Expr.(*FuncCall).Args[1].(*Literal)
	path.Parameter = true
	for _, tc := range []struct {
		path any
		want []any
	}{
		{"missing", []any{true, nil}},
		{"meta.name", []any{nil, "last"}},
		{nil, []any{nil, nil}},
		{"missing", []any{true, nil}},
	} {
		path.BindValue(tc.path, false)
		rs, err := Execute(t.Context(), db, "default", stmt)
		if err != nil || len(rs.Rows) != 2 || rs.Rows[0]["field"] != tc.want[0] || rs.Rows[1]["field"] != tc.want[1] {
			t.Fatalf("rebound path %v: %+v, %v", tc.path, rs, err)
		}
	}
	// A projected alias shadows the key. Sort by the field before LIMIT.
	shadow := executeIndexSQL(t, db, "SELECT JSON_GET(document, 'meta.name') AS id FROM docs WHERE id IN ('z','b') ORDER BY id LIMIT 1")
	if len(shadow.Rows) != 1 || shadow.Rows[0]["id"] != "last" {
		t.Fatalf("ORDER BY alias: %v", shadow.Rows)
	}
	const query = "SELECT JSON_GET(document, 'meta.name') AS field FROM docs WHERE id IN ('a','b','z','q','z') ORDER BY id"
	for _, tc := range []struct {
		suffix string
		want   []any
	}{
		{"", []any{"München", "line\nbreak", nil, "last"}},
		{" DESC LIMIT 2 OFFSET 1", []any{nil, "line\nbreak"}},
	} {
		rs, err := ExecuteColumnar(t.Context(), db, "default", mustParse(query+tc.suffix))
		if err != nil || rs.RowCount != len(tc.want) || !slices.Equal(rs.Values[0], tc.want) {
			t.Fatalf("document fields %+v: %v", rs, err)
		}
	}
}

func checkPagedKeyCancellation(t *testing.T, db *storage.DB, keys []string) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	sql := "SELECT value FROM kv WHERE key IN (" + strings.Join(keys, ",") + ")"
	stream, err := ExecuteStreamWithOptions(ctx, db, "default", mustParse(sql), StreamOptions{Buffer: 0})
	if err != nil {
		t.Fatal(err)
	}
	if !stream.Next() {
		t.Fatal(stream.Err())
	}
	cancel()
	_ = stream.Close()
	if !errors.Is(stream.Err(), context.Canceled) {
		t.Fatalf("cancelled stream: %v", stream.Err())
	}
	rs := executeIndexSQL(t, db, sql+" LIMIT 2 OFFSET 33")
	if len(rs.Rows) != 2 || string(rs.Rows[0]["value"].([]byte)) != "k063" {
		t.Fatalf("page across batches: %v", rs.Rows)
	}
}
