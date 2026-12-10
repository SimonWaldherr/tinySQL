package pager

import (
	"bytes"
	"encoding/binary"
	"math/rand"
	"path/filepath"
	"testing"
)

func TestLegacyV2SnappyWALFixture(t *testing.T) {
	// The first page was encoded with github.com/golang/snappy v1.0.0.
	// The second page exercises every Snappy copy tag, including the 32-bit
	// offset form, and was verified with the upstream decoder.
	path := filepath.Join("testdata", "wal-v2-snappy.wal")
	records, err := ReadAllRecords(path)
	if err != nil {
		t.Fatal(err)
	}
	wantTypes := []WALRecordType{WALRecordBegin, WALRecordPageImage, WALRecordPageImage, WALRecordCommit}
	if len(records) != len(wantTypes) {
		t.Fatalf("read %d records, want %d", len(records), len(wantTypes))
	}
	for i, record := range records {
		if record.Type != wantTypes[i] || record.TxID != 23 || record.LSN != LSN(i+1) {
			t.Fatalf("record %d: type=%s tx=%d lsn=%d", i, record.Type, record.TxID, record.LSN)
		}
	}
	const pattern = "legacy Snappy WAL \x00 data \x0f \xfe\n"
	first := make([]byte, MinPageSize)
	for i := range first {
		first[i] = pattern[i%len(pattern)]
	}
	second := bytes.Repeat([]byte{48}, MinPageSize)
	for i := range second[:64] {
		second[i] = byte(i)
	}
	for i := 64; i < 77; i++ {
		second[i] = byte(48 + (i-64)%4)
	}
	for i, want := range [][]byte{first, second} {
		record := records[i+1]
		if record.PageID != PageID(i+7) || !bytes.Equal(record.Data, want) {
			t.Fatalf("page image %d: id=%d size=%d match=%t", i, record.PageID, len(record.Data), bytes.Equal(record.Data, want))
		}
	}
}

func FuzzSnappyWALPage(f *testing.F) {
	for size := MinPageSize; size <= MaxPageSize; size *= 2 {
		page := make([]byte, size)
		for i := size / 2; i < size; i++ {
			page[i] = byte(i % 197)
		}
		payload, ok := compressWALPage(nil, page)
		if !ok {
			f.Fatalf("could not compress %d-byte test page", size)
		}
		decoded, err := decodeSnappyWALPage(make([]byte, size), payload)
		if err != nil || !bytes.Equal(decoded, page) {
			f.Fatalf("%d-byte test page did not round trip: %v", size, err)
		}
		f.Add(payload)
	}
	for _, tags := range [][]byte{
		nil,                               // missing page data
		{0, 'a', 2, 0, 0},                 // zero copy offset
		{3, 1, 0, 0},                      // truncated COPY_4 offset
		{63 << 2, 0xff, 0xff, 0xff, 0xff}, // literal longer than the page
	} {
		payload := append(binary.AppendUvarint(nil, MinPageSize), tags...)
		if _, err := decodeSnappyWALPage(make([]byte, MinPageSize), payload); err == nil {
			f.Fatalf("accepted malformed Snappy tags %x", tags)
		}
		f.Add(payload)
	}

	f.Fuzz(func(t *testing.T, payload []byte) {
		size, _ := binary.Uvarint(payload)
		if size < MinPageSize || size > MaxPageSize || size&(size-1) != 0 || uint64(len(payload)) >= size {
			return
		}
		decoded, err := decodeSnappyWALPage(make([]byte, int(size)), payload)
		if err != nil {
			return
		}
		encoded, ok := compressWALPage(nil, decoded)
		if !ok {
			return
		}
		roundTrip, err := decodeSnappyWALPage(make([]byte, int(size)), encoded)
		if err != nil || !bytes.Equal(roundTrip, decoded) {
			t.Fatalf("%d-byte decoded page did not round trip: %v", size, err)
		}
	})
}

func BenchmarkAppendWALPages(b *testing.B) {
	random := rand.New(rand.NewSource(42))
	sparse := make([]byte, DefaultPageSize)
	_, _ = random.Read(sparse[:DefaultPageSize/8])
	dense := make([]byte, DefaultPageSize)
	for i := 0; i+32 <= len(dense); i += 32 {
		binary.LittleEndian.PutUint64(dense[i:], uint64(i*107))
		copy(dense[i+8:i+32], "record:state=queued;tag=x")
	}
	incompressible := make([]byte, DefaultPageSize)
	_, _ = random.Read(incompressible)
	for _, workload := range []struct {
		name string
		page []byte
	}{
		{"sparse", sparse},
		{"dense", dense},
		{"incompressible", incompressible},
	} {
		b.Run(workload.name, func(b *testing.B) {
			wal, err := OpenWALFile(filepath.Join(b.TempDir(), "benchmark.wal"), DefaultPageSize)
			if err != nil {
				b.Fatal(err)
			}
			defer wal.Close()
			record := WALRecord{Type: WALRecordPageImage, TxID: 1, PageID: 7, Data: workload.page}
			var written int64
			var pending int
			b.SetBytes(DefaultPageSize)
			b.ReportAllocs()
			for b.Loop() {
				before := wal.writePos
				if _, err := wal.AppendRecord(&record); err != nil {
					b.Fatal(err)
				}
				written += wal.writePos - before
				pending++
				if pending == 1024 {
					b.StopTimer()
					if err := wal.Truncate(); err != nil {
						b.Fatal(err)
					}
					pending = 0
					b.StartTimer()
				}
			}
			b.ReportMetric(float64(written)/float64(b.N), "wal-bytes/op")
		})
	}
}
