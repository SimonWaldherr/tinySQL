package storage

import (
	"bytes"
	"compress/gzip"
	"encoding/gob"
	"errors"
	"io"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"testing"
)

func TestCompactSnapshotSizeAndRoundTrip(t *testing.T) {
	const n = 32_768
	dir := t.TempDir()
	db := NewDB()
	t.Cleanup(func() { _ = db.Close() })
	table := NewTable("readings", []Column{
		{Name: "id", Type: IntType},
		{Name: "recorded_at", Type: Int64Type},
		{Name: "label", Type: TextType},
		{Name: "valid", Type: BoolType},
	}, false)
	table.Rows = make([][]any, n)
	for i := range n {
		var label any
		if i%7 != 0 {
			label = "active"
		}
		table.Rows[i] = []any{i, int64(1_730_000_000 + i), label, i%2 == 0}
	}
	if err := db.Put("default", table); err != nil {
		t.Fatal(err)
	}
	meta := NewTable("metadata", []Column{{Name: "name", Type: TextType}, {Name: "value", Type: JsonType}}, false)
	meta.Rows = [][]any{{"tag", map[string]any{"source": "sensor"}}}
	if err := meta.CreateSecondaryIndex("by_name", []string{"name"}, true); err != nil {
		t.Fatal(err)
	}
	if err := db.Put("aux", meta); err != nil {
		t.Fatal(err)
	}
	if err := db.Catalog().RegisterView("public", "active_readings", "SELECT id FROM readings WHERE valid"); err != nil {
		t.Fatal(err)
	}

	for _, extension := range []string{".gob", ".gob.gz"} {
		t.Run(extension, func(t *testing.T) {
			legacyPath := filepath.Join(dir, "legacy"+extension)
			compactPath := filepath.Join(dir, "compact"+extension)
			if err := SaveToFile(db, legacyPath); err != nil {
				t.Fatal(err)
			}
			if err := SaveCompactToFile(db, compactPath); err != nil {
				t.Fatal(err)
			}
			legacy, err := os.Stat(legacyPath)
			if err != nil {
				t.Fatal(err)
			}
			compact, err := os.Stat(compactPath)
			if err != nil {
				t.Fatal(err)
			}
			t.Logf("%d readings: %d bytes legacy, %d bytes compact", n, legacy.Size(), compact.Size())
			if compact.Size() >= legacy.Size() {
				t.Fatal("compact snapshot is larger than the legacy snapshot")
			}
			restored, err := LoadFromFile(compactPath)
			if err != nil {
				t.Fatal(err)
			}
			defer restored.Close()
			got, err := restored.Get("default", table.Name)
			if err != nil || !reflect.DeepEqual(got.Rows, table.Rows) {
				t.Fatalf("readings did not round-trip: %v", err)
			}
			got, err = restored.Get("aux", meta.Name)
			if err != nil || !reflect.DeepEqual(got.Rows, meta.Rows) {
				t.Fatalf("metadata did not round-trip: %v", err)
			}
			ids, err := got.LookupSecondaryIndexPoint(got.Indexes["by_name"], []any{"tag"})
			if err != nil || len(ids) != 1 || ids[0] != 0 {
				t.Fatalf("index lookup returned %v, error %v", ids, err)
			}
			if _, ok := restored.Catalog().GetView("public", "active_readings"); !ok {
				t.Fatal("catalog view missing")
			}
		})
	}
}

func TestCompactSnapshotDecoderReuseKeepsBlockValuesIndependent(t *testing.T) {
	const width = 4
	blocks := [][][]any{
		{{nil, "first", []byte{1, 2}, []float64{1, 2}}, {23, nil, nil, []float64{3}}},
		{{40, "second", []byte{4, 5}, []float64{4, 5}}},
		{{int64(99), "changed type", []byte{6}, nil}},
		{{true, "first fallback", []byte{7}, nil}, {12, nil, nil, []float64{8}}},
		{{false, "second fallback", []byte{9}, nil}, {34, nil, nil, []float64{10}}},
		{{nil, nil, nil, nil}},
		{{56, "last", []byte{11}, []float64{11}}},
	}
	var want [][]any
	for _, block := range blocks {
		want = append(want, block...)
	}
	var wire bytes.Buffer
	enc := gob.NewEncoder(&wire)
	if err := enc.Encode(1); err != nil {
		t.Fatal(err)
	}
	header := compactSnapshotTable{
		Table: diskTable{Name: "test", Cols: make([]diskColumn, width)},
		Rows:  len(want), Blocks: len(blocks),
	}
	if err := enc.Encode(header); err != nil {
		t.Fatal(err)
	}
	var packer compactGobPacker
	for _, rows := range blocks {
		if err := enc.Encode(packer.pack(rows, width)); err != nil {
			t.Fatal(err)
		}
	}
	dec := gob.NewDecoder(bytes.NewReader(wire.Bytes()))
	tables, err := readSnapshotTables(dec, true, false)
	if err != nil {
		t.Fatal(err)
	}
	if len(tables) != 1 || !reflect.DeepEqual(tables[0].Rows, want) {
		t.Fatalf("decoded tables: %#v; want rows %#v", tables, want)
	}
	dec = gob.NewDecoder(bytes.NewReader(wire.Bytes()))
	if _, err := readSnapshotTables(dec, true, true); err != nil {
		t.Fatalf("skip compact snapshot tables: %v", err)
	}
}

func TestCompactSnapshotPreservesFileFormatAndCheckpointFields(t *testing.T) {
	path := filepath.Join(t.TempDir(), "checkpoint.gob.gz")
	db := NewDB()
	t.Cleanup(func() { _ = db.Close() })
	table := NewTable("events", []Column{{Name: "id", Type: IntType}}, false)
	table.Rows = [][]any{{42}}
	if err := db.Put("default", table); err != nil {
		t.Fatal(err)
	}
	if err := SaveCompactToFile(db, path); err != nil {
		t.Fatal(err)
	}
	reopened, err := OpenDB(StorageConfig{Mode: ModeMemory, Path: path})
	if err != nil {
		t.Fatal(err)
	}
	if err := reopened.Close(); err != nil {
		t.Fatal(err)
	}
	if err := withSnapshotFile(path, func(r io.Reader) error {
		_, compact, err := snapshotDecoder(r)
		if err == nil && !compact {
			t.Error("closing a memory database converted its compact snapshot")
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}

	reopened, err = LoadFromFile(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = reopened.Close() })
	if err := SaveToFile(reopened, path, uint64(42), uint64(7), uint64(40)); err != nil {
		t.Fatal(err)
	}
	for _, tt := range []struct {
		read func(string) (uint64, error)
		want uint64
	}{{ReadCheckpointWatermark, 42}, {ReadCheckpointEpoch, 7}, {ReadCheckpointDataWatermark, 40}} {
		if got, err := tt.read(path); err != nil || got != tt.want {
			t.Fatalf("checkpoint field %d, want %d, error %v", got, tt.want, err)
		}
	}
	corruptGzipTrailer(t, path)
	if _, err := LoadFromFile(path); !errors.Is(err, gzip.ErrChecksum) {
		t.Fatalf("read corrupt snapshot: %v", err)
	}
	if _, err := ReadCheckpointWatermark(path); !errors.Is(err, gzip.ErrChecksum) {
		t.Fatalf("read corrupt checkpoint: %v", err)
	}
}

func TestCompactSnapshotRequiresSupportingReader(t *testing.T) {
	var out bytes.Buffer
	if err := encodeSnapshot(&out, nil, diskCatalog{}, true, false, nil); err != nil {
		t.Fatal(err)
	}
	data := out.Bytes()
	var legacy []diskTable
	if err := gob.NewDecoder(bytes.NewReader(data)).Decode(&legacy); err == nil || errors.Is(err, io.EOF) {
		t.Fatalf("legacy reader treated the new format as a table dump or an empty file: %v", err)
	}
	for _, cut := range []int{1, len(compactSnapshotMagic), len(data) - 1} {
		if _, err := LoadFromBytes(data[:cut]); err == nil {
			t.Fatalf("accepted compact snapshot cut at byte %d", cut)
		}
	}
}

func TestCompactSnapshotRejectsUnsubstantiatedRowCount(t *testing.T) {
	var out bytes.Buffer
	out.WriteString(compactSnapshotMagic)
	enc := gob.NewEncoder(&out)
	for _, value := range []any{
		1,
		compactSnapshotTable{Table: diskTable{Name: "events"}, Rows: math.MaxInt, Blocks: math.MaxInt},
		compactGobBlock{RowCount: 1, Rows: [][]any{{"only row"}}},
	} {
		if err := enc.Encode(value); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := LoadFromReader(&out); !errors.Is(err, io.EOF) {
		t.Fatalf("read truncated snapshot: %v", err)
	}
}

func TestCompactSnapshotWatermarkRequiresValidBlocks(t *testing.T) {
	var out bytes.Buffer
	out.WriteString(compactSnapshotMagic)
	enc := gob.NewEncoder(&out)
	for _, value := range []any{
		1,
		compactSnapshotTable{
			Table: diskTable{Name: "events", Cols: []diskColumn{{Name: "id", Type: IntType}}}, Rows: 1, Blocks: 1,
		},
		compactGobBlock{RowCount: 1, Columns: []compactGobColumn{{Kind: compactGobInt}}},
		diskCatalog{},
		uint64(123),
	} {
		if err := enc.Encode(value); err != nil {
			t.Fatal(err)
		}
	}
	path := filepath.Join(t.TempDir(), "invalid.gob")
	if err := os.WriteFile(path, out.Bytes(), 0o600); err != nil {
		t.Fatal(err)
	}
	if watermark, err := ReadCheckpointWatermark(path); err == nil || watermark != 0 {
		t.Fatalf("read corrupt snapshot watermark: %d, %v", watermark, err)
	}
}

func TestCompactSnapshotRejectsLazyBackends(t *testing.T) {
	for _, mode := range []StorageMode{ModeDisk, ModeHybrid} {
		t.Run(mode.String(), func(t *testing.T) {
			dir := t.TempDir()
			cfg := StorageConfig{Mode: mode, Path: filepath.Join(dir, "database")}
			db, err := OpenDB(cfg)
			if err != nil {
				t.Fatal(err)
			}
			table := NewTable("events", []Column{{Name: "id", Type: IntType}}, false)
			table.Rows = [][]any{{42}}
			if err := db.Put("default", table); err != nil {
				t.Fatal(err)
			}
			if err := db.Close(); err != nil {
				t.Fatal(err)
			}
			reopened, err := OpenDB(cfg)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = reopened.Close() })
			path := filepath.Join(dir, "backup.gob")
			if err := SaveCompactToFile(reopened, path); err == nil {
				t.Fatal("created a compact snapshot from a lazy backend")
			}
			if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("rejected export created a file: %v", err)
			}
		})
	}
}

func TestCompactSnapshotFailedSaveKeepsPreviousFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "backup.gob")
	db := NewDB()
	t.Cleanup(func() { _ = db.Close() })
	table := NewTable("events", []Column{{Name: "id", Type: IntType}}, false)
	table.Rows = [][]any{{42}}
	if err := db.Put("default", table); err != nil {
		t.Fatal(err)
	}
	if err := SaveCompactToFile(db, path); err != nil {
		t.Fatal(err)
	}
	original, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	table.Rows = append(table.Rows, []any{make(chan int)})
	if err := SaveCompactToFile(db, path); err == nil {
		t.Fatal("snapshot accepted a channel value")
	}
	got, err := os.ReadFile(path)
	if err != nil || !bytes.Equal(got, original) {
		t.Fatalf("failed write changed the previous snapshot: %v", err)
	}
}

func TestSnapshotByteReadersPreserveMetadata(t *testing.T) {
	db := NewDB()
	defer db.Close()
	table := NewTable("items", []Column{{Name: "id", Type: IntType}}, false)
	table.Rows = [][]any{{42}}
	if err := db.Put("default", table); err != nil {
		t.Fatal(err)
	}
	for _, compact := range []bool{false, true} {
		var buf bytes.Buffer
		dump, catalog := snapshotForCheckpoint(db)
		if err := encodeSnapshot(&buf, dump, catalog, compact, false, []any{uint64(123)}); err != nil {
			t.Fatal(err)
		}
		for _, reader := range []io.Reader{bytes.NewReader(buf.Bytes()), &buf} {
			var watermark uint64
			loaded, err := LoadFromReader(reader, &watermark)
			if err != nil {
				t.Fatalf("compact=%t reader=%T: %v", compact, reader, err)
			}
			got, err := loaded.Get("default", "items")
			if err != nil || len(got.Rows) != 1 || got.Rows[0][0] != 42 || watermark != 123 {
				t.Fatalf("compact=%t reader=%T: incomplete image", compact, reader)
			}
			loaded.Close()
		}
	}
}
