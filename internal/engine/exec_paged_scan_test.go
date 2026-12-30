package engine

import (
	"bytes"
	"context"
	"errors"
	"reflect"
	"testing"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

// The secondary index spans more than one batch of locators. The physical
// order differs from both the unique index and the sort order.
func pagedScanFixture(t *testing.T, n, size int) (*storage.DB, *storage.DB) {
	t.Helper()
	dir := t.TempDir()
	builder, err := storage.OpenPagedArtifactBuilder(dir, 2<<20, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer builder.Close()
	table := storage.NewTable("features", []storage.Column{
		{Name: "id", Type: storage.IntType}, {Name: "tile", Type: storage.IntType},
		{Name: "payload", Type: storage.BlobType}, {Name: "score", Type: storage.IntType},
		{Name: "name", Type: storage.TextType}, {Name: "tag", Type: storage.BlobType},
	}, false)
	if err := table.CreateSecondaryIndex("by_id", []string{"id"}, true); err != nil {
		t.Fatal(err)
	}
	if err := table.CreateSecondaryIndex("by_tile", []string{"tile"}, false); err != nil {
		t.Fatal(err)
	}
	if err := builder.Backend().SaveTable("default", table); err != nil {
		t.Fatal(err)
	}
	for i := range n {
		var score any = int64(i % 13)
		if i%7 == 0 {
			score = nil
		}
		table.Rows = append(table.Rows, []any{int64(n - i), int64(i % 2), bytes.Repeat([]byte{byte(i)}, size),
			score, []string{"lake", "land", "city"}[i%3], []byte{byte(i % 23)}})
	}
	for _, batch := range [][][]any{table.Rows[:n/2], table.Rows[n/2:]} {
		if ok, err := builder.AppendRowsFast("default", table.Name, batch); !ok || err != nil {
			t.Fatalf("append: %t %v", ok, err)
		}
	}
	if err := builder.Close(); err != nil {
		t.Fatal(err)
	}
	db, err := storage.OpenDB(storage.StorageConfig{Path: dir, Mode: storage.ModePagedIndex, ReadOnly: true, MaxMemoryBytes: 64 << 10})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	resident := storage.NewDB()
	t.Cleanup(func() { resident.Close() })
	if err := table.RebuildSecondaryIndexes(); err != nil {
		t.Fatal(err)
	}
	if err := resident.Put("default", table); err != nil {
		t.Fatal(err)
	}
	return db, resident
}

func TestPagedSelectMatchesResident(t *testing.T) {
	db, resident := pagedScanFixture(t, 2111, 1024)
	for _, sql := range []string{
		"SELECT * FROM features LIMIT 13 OFFSET 61",
		"SELECT 1 AS one FROM features LIMIT 5 OFFSET 5000",
		"SELECT id FROM features WHERE score IS NULL LIMIT 7 OFFSET 5",
		"SELECT id, name FROM features WHERE tile=0 ORDER BY score DESC, id LIMIT 8 OFFSET 4",
		"SELECT id, tag FROM features WHERE tile=1 AND score IN (3,4) ORDER BY score LIMIT 15",
		"SELECT id, payload FROM features WHERE id BETWEEN 10 AND 1801 ORDER BY score NULLS LAST, tag LIMIT 10 OFFSET 40",
		"SELECT id, name FROM features WHERE id BETWEEN 20 AND 1900 LIMIT 9 OFFSET 4",
		"SELECT id, score*2 AS rankval FROM features WHERE name LIKE 'la%' ORDER BY rankval, id DESC LIMIT 10",
		"SELECT id, tag FROM features WHERE name='city' ORDER BY score DESC, id",
		"SELECT id FROM features WHERE ROW_TO_TEXT() LIKE '%lake%' LIMIT 2",
		"SELECT DISTINCT name, tile FROM features WHERE score>2 ORDER BY name, tile LIMIT 3 OFFSET 2",
		"SELECT DISTINCT tag FROM features LIMIT 12 OFFSET 4",
		"SELECT id FROM features WHERE score>100 ORDER BY score LIMIT 1",
	} {
		t.Run(sql, func(t *testing.T) {
			stmt := mustParse(sql)
			want, err := Execute(t.Context(), resident, "default", stmt)
			if err != nil {
				t.Fatal(err)
			}
			got, err := Execute(t.Context(), db, "default", stmt)
			if err != nil || !reflect.DeepEqual(got, want) {
				t.Fatalf("rows differ, error %v", err)
			}
			col, err := ExecuteColumnar(t.Context(), db, "default", stmt)
			if err != nil || !reflect.DeepEqual(*col, columnarFromRows(want)) {
				t.Fatalf("columnar result differs, error %v", err)
			}
			if stats := db.BackendStats(); stats.LoadCount != 0 || stats.PinnedPages != 0 {
				t.Fatalf("unexpected table load or pin: %+v", stats)
			}
		})
	}
}

func TestPagedSelectCancellation(t *testing.T) {
	db, _ := pagedScanFixture(t, 71, 1024)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	env := ExecEnv{ctx: ctx, db: db, tenant: "default"}
	stmt := mustParse("SELECT id FROM features ORDER BY score LIMIT 3").(*Select)
	plan, ok, err := buildSimpleSelectPlan(env, stmt)
	if err != nil || !ok || plan.pagedSource == nil {
		t.Fatalf("plan: %t %v", ok, err)
	}
	cancel()
	if err := readPagedSelect(env, plan); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled scan: %v", err)
	}
	if stats := db.BackendStats(); stats.LoadCount != 0 || stats.PinnedPages != 0 {
		t.Fatalf("unexpected table load or pin: %+v", stats)
	}
}

func TestPagedStreamLargeRows(t *testing.T) {
	// Even one projected row exceeds the batch target. The index may
	// reach EOF before its last batch of row positions has been read.
	const n, size = 9, 300 << 10
	db, _ := pagedScanFixture(t, n, size)
	for _, suffix := range []string{"", " WHERE tile=0"} {
		stream, err := ExecuteStreamWithOptions(t.Context(), db, "default", mustParse("SELECT id, payload FROM features"+suffix), StreamOptions{})
		if err != nil {
			t.Fatal(err)
		}
		var ids []int
		var blobs [][]byte
		for stream.Next() {
			row := stream.Row()
			ids = append(ids, expectAsInt(t, row["id"]))
			blobs = append(blobs, row["payload"].([]byte))
		}
		if err := stream.Err(); err != nil {
			t.Fatal(err)
		}
		stream.Close()
		step := 1
		if suffix != "" {
			step = 2
		}
		if len(ids) != (n+step-1)/step {
			t.Fatalf("wrong stream length: %v", ids)
		}
		for i, id := range ids {
			if id != n-i*step || !bytes.Equal(blobs[i], bytes.Repeat([]byte{byte(i * step)}, size)) {
				t.Fatalf("bad stream row %d: id=%d", i, id)
			}
		}
	}
	stream, err := ExecuteStreamWithOptions(t.Context(), db, "default", mustParse("SELECT name FROM features"), StreamOptions{})
	if err != nil || !stream.Next() {
		t.Fatalf("first row: %v", err)
	}
	stream.Close()
	if err := stream.Err(); err != nil {
		t.Fatal(err)
	}
	if stats := db.BackendStats(); stats.LoadCount != 0 || stats.PinnedPages != 0 {
		t.Fatalf("unexpected table load or pin: %+v", stats)
	}
}

// Older batch writers populated only unique secondary indexes. A partially
// populated posting list must not be used to exclude matching rows.
func TestPagedPartialIndexFallsBackToScan(t *testing.T) {
	dir := t.TempDir()
	builder, err := storage.OpenPagedArtifactBuilder(dir, 2<<20, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer builder.Close()
	table := storage.NewTable("features", []storage.Column{{Name: "tile", Type: storage.IntType}}, false)
	if err := table.CreateSecondaryIndex("by_tile", []string{"tile"}, false); err != nil {
		t.Fatal(err)
	}
	backend := builder.Backend().(*storage.PagedIndexBackend)
	if err := backend.SaveTable("default", table); err != nil {
		t.Fatal(err)
	}
	rows := [][]any{{int64(7)}}
	if _, err := backend.AppendRows("default", table.Name, rows, nil); err != nil {
		t.Fatal(err)
	}
	if ok, err := builder.AppendRowsFast("default", table.Name, rows); !ok || err != nil {
		t.Fatalf("append: %t %v", ok, err)
	}
	if err := builder.Close(); err != nil {
		t.Fatal(err)
	}
	db, err := storage.OpenDB(storage.StorageConfig{Path: dir, Mode: storage.ModePagedIndex, ReadOnly: true, MaxMemoryBytes: 64 << 10})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	rs, err := Execute(t.Context(), db, "default", mustParse("SELECT COUNT(*) AS n FROM features WHERE tile=7"))
	if err != nil || len(rs.Rows) != 1 || expectAsInt(t, rs.Rows[0]["n"]) != 2 {
		t.Fatalf("partial index: %v, %v", rs, err)
	}
	if db.BackendStats().LoadCount != 0 {
		t.Fatal("loaded table for partial index")
	}
}
