package importer

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"
	"testing/iotest"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

func TestImportCSVStreamingErrors(t *testing.T) {
	input := "id\n" + strings.Repeat("1\n", 20000)
	for _, tc := range []struct {
		name   string
		source io.Reader
		opts   ImportOptions
		want   error
	}{
		{"limit during delimiter detection", strings.NewReader("id\n1\n2\n"), ImportOptions{MaxInputBytes: 5}, ErrInputTooLarge},
		{"source error during gzip detection", io.MultiReader(strings.NewReader("i"), failingCSVReader{}), ImportOptions{}, errCSVSource},
		{"source error during encoding detection", io.MultiReader(strings.NewReader("id"), failingCSVReader{}), ImportOptions{}, errCSVSource},
		{"truncated gzip header", strings.NewReader("\x1f\x8b"), ImportOptions{}, io.ErrUnexpectedEOF},
		{"limit during sampling", strings.NewReader(input), ImportOptions{SampleRecords: 20000, MaxInputBytes: 5000}, ErrInputTooLarge},
		{"limit during insert", strings.NewReader(input), ImportOptions{SampleRecords: 1, MaxInputBytes: 5000}, ErrInputTooLarge},
		{"source error", io.MultiReader(strings.NewReader(input), failingCSVReader{}), ImportOptions{SampleRecords: 1}, errCSVSource},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tc.opts.HeaderMode = "present"
			_, err := ImportCSV(context.Background(), storage.NewDB(), "default", "records", tc.source, &tc.opts)
			if !errors.Is(err, tc.want) {
				t.Fatalf("ImportCSV error = %v, want %v", err, tc.want)
			}
		})
	}
}

var errCSVSource = errors.New("source failed")

type failingCSVReader struct{}

func (failingCSVReader) Read([]byte) (int, error) { return 0, errCSVSource }

type finalChunkReader struct{ done bool }

func (r *finalChunkReader) Read(p []byte) (int, error) {
	if r.done {
		return 0, io.EOF
	}
	r.done = true
	return copy(p, []byte{'A', 0xff}), io.EOF
}

func TestStrictUTF8ReaderRejectsInvalidFinalChunk(t *testing.T) {
	_, err := io.ReadAll(newStrictUTF8Reader(&finalChunkReader{}))
	if err == nil || !strings.Contains(err.Error(), "invalid UTF-8") {
		t.Fatalf("error = %v, want invalid UTF-8", err)
	}
}

func TestStrictUTF8ReaderSplitRunes(t *testing.T) {
	// The four-byte rune starts in one 32 KiB buffer and ends in the next.
	input := strings.Repeat("a", (32<<10)-3) + "🌍é日"
	got, err := io.ReadAll(newStrictUTF8Reader(strings.NewReader(input)))
	if err != nil || string(got) != input {
		t.Fatalf("read %d of %d bytes: %v", len(got), len(input), err)
	}
	for _, tail := range []string{"", "\xf0", "\xf0\x9f", "\xf0\x9f\x8c"} {
		const valid = "a🌍é日"
		source := iotest.OneByteReader(strings.NewReader(valid + tail))
		got, err := io.ReadAll(newStrictUTF8Reader(source))
		if string(got) != valid || (err != nil) != (tail != "") {
			t.Errorf("tail %x: got %q, error %v", tail, got, err)
		}
	}
}

func TestImportCSVRejectsInvalidUTF16Surrogates(t *testing.T) {
	for _, data := range [][]byte{
		{0xff, 0xfe, 'x', 0, '\n', 0, 0x00, 0xd8},
		{0xfe, 0xff, 0, 'x', 0, '\n', 0xdc, 0x00},
	} {
		_, err := ImportCSV(context.Background(), storage.NewDB(), "default", "invalid", bytes.NewReader(data), nil)
		if err == nil || !strings.Contains(err.Error(), "invalid UTF-16 surrogate") {
			t.Fatalf("input %x: error = %v, want invalid UTF-16", data, err)
		}
	}
	decoded, err := decodeUTF16All(bufio.NewReader(bytes.NewReader([]byte{0xff, 0xfe, 0x3d, 0xd8, 0x00, 0xde})), false)
	if err != nil || string(decoded) != "😀" {
		t.Fatalf("valid surrogate pair: decoded = %q, error = %v", decoded, err)
	}
}

func TestImportCSVStrictTypesSkipsInvalidRow(t *testing.T) {
	db := storage.NewDB()
	result, err := ImportCSV(context.Background(), db, "default", "records", strings.NewReader("id\n1\ninvalid\n3\n"), &ImportOptions{
		HeaderMode: "present", StrictTypes: true, SampleRecords: 1, BatchSize: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	if result.RowsInserted != 2 || result.RowsSkipped != 1 {
		t.Fatalf("inserted/skipped = %d/%d, errors = %v", result.RowsInserted, result.RowsSkipped, result.Errors)
	}
	table, err := db.Get("default", "records")
	if err != nil {
		t.Fatal(err)
	}
	if len(table.Rows) != 2 || fmt.Sprint(table.Rows[1][0]) != "3" {
		t.Fatalf("rows = %v", table.Rows)
	}
}

func BenchmarkPrepareUTF16CSV(b *testing.B) {
	data := append([]byte{0xff, 0xfe}, bytes.Repeat([]byte{'1', 0, ',', 0, 'a', 0, 'b', 0, 'c', 0, '\n', 0}, 50000)...)
	b.SetBytes(int64(len(data)))
	b.ReportAllocs()
	for b.Loop() {
		r, _, _, err := prepareReader(b.Context(), bytes.NewReader(data), &ImportOptions{})
		if err != nil {
			b.Fatal(err)
		}
		if n, err := io.Copy(io.Discard, r); err != nil || n != 300000 {
			b.Fatalf("bytes=%d err=%v", n, err)
		}
	}
}

func TestPrepareUTF16FragmentedInput(t *testing.T) {
	for _, tc := range []struct {
		encoding string
		data     []byte
	}{
		{"utf-16le", []byte{0xff, 0xfe, 'a', 0, 0x3d, 0xd8, 0, 0xde}},
		{"utf-16be", []byte{0xfe, 0xff, 0, 'a', 0xd8, 0x3d, 0xde, 0}},
	} {
		r, enc, _, err := prepareReader(t.Context(), iotest.OneByteReader(bytes.NewReader(tc.data)), &ImportOptions{})
		if err != nil || enc != tc.encoding {
			t.Fatalf("encoding=%s err=%v", enc, err)
		}
		if data, err := io.ReadAll(r); err != nil || string(data) != "a😀" {
			t.Fatalf("data=%q err=%v", data, err)
		}
		_, _, _, err = prepareReader(t.Context(), bytes.NewReader(append(tc.data, 1)), &ImportOptions{})
		if err == nil || !strings.Contains(err.Error(), "odd UTF-16") {
			t.Fatalf("odd input: %v", err)
		}
		_, _, _, err = prepareReader(t.Context(), bytes.NewReader(tc.data), &ImportOptions{MaxInputBytes: 7})
		if !errors.Is(err, ErrInputTooLarge) {
			t.Fatalf("limit: %v", err)
		}
	}
}
