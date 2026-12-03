package pager

import (
	"bytes"
	"encoding/binary"
	"math/rand"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/golang/snappy"
)

func TestWALReplaysRawAndCompactPages(t *testing.T) {
	for _, tt := range []struct {
		name    string
		version uint32
	}{{"legacy", walVersionFullPages}, {"current", WALVersion}} {
		t.Run(tt.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "mixed.pages")
			p, err := OpenPager(PagerConfig{DBPath: path})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				_ = p.file.Close()
				_ = p.wal.Close()
			})
			if tt.version == walVersionFullPages {
				p.wal.version = tt.version
				if err := p.wal.writeHeader(); err != nil {
					t.Fatal(err)
				}
			}

			txID, err := p.BeginTx()
			if err != nil {
				t.Fatal(err)
			}
			random := rand.New(rand.NewSource(42))
			pages := make(map[PageID][]byte)
			var compactPage, rawPage PageID
			for i := range 3 {
				id, page := p.AllocPage()
				p.UnpinPage(id)
				copy(page, NewPage(p.pageSize, PageTypeOverflow, id))
				switch i {
				case 0:
					compactPage = id
					copy(page[PageHeaderSize:], bytes.Repeat([]byte{123}, p.pageSize-PageHeaderSize))
				case 1:
					rawPage = id
					_, _ = random.Read(page[PageHeaderSize:])
				}
				if err := p.writeTreePage(txID, id, page); err != nil {
					t.Fatal(err)
				}
				pages[id] = bytes.Clone(page)
			}
			if err := p.CommitTx(txID); err != nil {
				t.Fatal(err)
			}
			if err := p.wal.Close(); err != nil {
				t.Fatal(err)
			}
			if err := p.file.Close(); err != nil {
				t.Fatal(err)
			}

			_, err = scanWALFile(path+".wal", func(rec WALRecord, info walFrameInfo) error {
				switch rec.PageID {
				case compactPage:
					if tt.version == WALVersion && (info.flags != walFlagSnappy || info.size-WALRecHdrSize >= DefaultPageSize) {
						t.Errorf("compressible page uses flags=%#x with %d stored bytes", info.flags, info.size-WALRecHdrSize)
					}
					if tt.version == walVersionFullPages && (info.flags != 0 || !bytes.Equal(rec.Data, pages[compactPage])) {
						t.Error("legacy page is not the raw page image")
					}
				case rawPage:
					if info.flags != 0 || !bytes.Equal(rec.Data, pages[rawPage]) {
						t.Error("incompressible page is not the raw page image")
					}
				}
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}
			records, err := ReadAllRecords(path + ".wal")
			if err != nil || len(records) != 5 {
				t.Fatalf("read WAL: %d records, err=%v", len(records), err)
			}
			for _, record := range records[1:4] {
				if record.Type != WALRecordPageImage || !bytes.Equal(record.Data, pages[record.PageID]) {
					t.Fatalf("read WAL: wrong full image for page %d", record.PageID)
				}
			}
			info, err := InspectWAL(path + ".wal")
			if err != nil || info.PageImages != 3 || info.Committed != 1 {
				t.Fatalf("inspect WAL: %+v, err=%v", info, err)
			}
			recovered, err := OpenPager(PagerConfig{DBPath: path})
			if err != nil {
				t.Fatal(err)
			}
			defer recovered.Close()
			if recovered.wal.version != tt.version {
				t.Fatalf("WAL version after recovery = %d, want %d", recovered.wal.version, tt.version)
			}
			for id, want := range pages {
				got, err := recovered.readPageRaw(id)
				if err != nil || !bytes.Equal(got, want) {
					t.Fatalf("recover page %d: delivered %d bytes, err=%v", id, len(got), err)
				}
			}
		})
	}
}

func TestRecoveryRejectsMalformedCompactWALPage(t *testing.T) {
	for _, tt := range []struct {
		name    string
		payload []byte
		wantErr string
	}{
		{"wrong size", snappy.Encode(nil, make([]byte, DefaultPageSize/2)), "Snappy page size"},
		{"invalid block", binary.AppendUvarint(nil, DefaultPageSize), "decode WAL page"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "invalid.pages")
			p, err := OpenPager(PagerConfig{DBPath: path})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				_ = p.file.Close()
				_ = p.wal.Close()
			})
			w := p.wal
			txID, err := p.BeginTx()
			if err != nil {
				t.Fatal(err)
			}
			id, page := p.AllocPage()
			p.UnpinPage(id)
			copy(page, NewPage(p.pageSize, PageTypeOverflow, id))
			if err := p.writeTreePage(txID, id, page); err != nil {
				t.Fatal(err)
			}
			record := &WALRecord{Type: WALRecordPageImage, TxID: txID, PageID: id + 1, LSN: w.nextLSN}
			frame := marshalWALRecord(nil, record, walFlagSnappy, tt.payload)
			if _, err := w.f.WriteAt(frame, w.writePos); err != nil {
				t.Fatal(err)
			}
			w.writePos += int64(len(frame))
			w.nextLSN++
			if err := p.CommitTx(txID); err != nil {
				t.Fatal(err)
			}
			originalSize := w.writePos
			if err := w.Close(); err != nil {
				t.Fatal(err)
			}
			if err := p.file.Close(); err != nil {
				t.Fatal(err)
			}
			before, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			recovered, err := OpenPager(PagerConfig{DBPath: path})
			if err == nil {
				_ = recovered.Close()
				t.Fatal("recovered a committed WAL page with invalid Snappy data")
			}
			if !strings.Contains(err.Error(), tt.wantErr) {
				t.Fatalf("recover: got %v, want %q", err, tt.wantErr)
			}
			after, err := os.ReadFile(path)
			if err != nil || !bytes.Equal(before, after) {
				t.Fatalf("failed recovery changed the main file: before=%d bytes after=%d bytes err=%v",
					len(before), len(after), err)
			}
			info, err := os.Stat(path + ".wal")
			if err != nil || info.Size() != originalSize {
				t.Fatalf("failed recovery did not retain the WAL: %v, err=%v", info, err)
			}
		})
	}
}
