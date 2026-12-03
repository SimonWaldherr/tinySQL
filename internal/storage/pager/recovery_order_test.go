package pager

import (
	"fmt"
	"io"
	"os"
	"path/filepath"
	"testing"
)

func recoveryPageImage(t *testing.T, pageID PageID, value string) []byte {
	t.Helper()
	buf := NewPage(DefaultPageSize, PageTypeBTreeLeaf, pageID)
	leaf := InitBTreePage(buf, pageID, true)
	if _, err := leaf.InsertLeafEntry(LeafEntry{Key: []byte("key"), Value: []byte(value)}); err != nil {
		t.Fatal(err)
	}
	SetPageCRC(buf)
	return buf
}

func TestRecoveryLatestCommittedPageImage(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "recovery.db")
	p, err := OpenPager(PagerConfig{DBPath: dbPath})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = p.wal.Close()
		_ = p.file.Close()
	})
	pageID, _ := p.AllocPage()
	p.UnpinPage(pageID)
	const commits = 32
	for i := 0; i < commits; i++ {
		txID, err := p.BeginTx()
		if err != nil {
			t.Fatal(err)
		}
		if err := p.WritePage(txID, pageID, recoveryPageImage(t, pageID, fmt.Sprint(i))); err != nil {
			t.Fatal(err)
		}
		if err := p.CommitTx(txID); err != nil {
			t.Fatal(err)
		}
	}
	// Simulate loss of the cache without a checkpoint: every acknowledged
	// version of this page exists only in the WAL.
	if err := p.wal.Close(); err != nil {
		t.Fatal(err)
	}
	if err := p.file.Close(); err != nil {
		t.Fatal(err)
	}
	recovered, err := OpenPager(PagerConfig{DBPath: dbPath})
	if err != nil {
		t.Fatal(err)
	}
	defer recovered.Close()
	buf, err := recovered.ReadPage(pageID)
	if err != nil {
		t.Fatal(err)
	}
	defer recovered.UnpinPage(pageID)
	got := string(WrapBTreePage(buf).GetLeafEntry(0).Value)
	if want := fmt.Sprint(commits - 1); got != want {
		t.Fatalf("recovery restored %q, want latest committed value %q", got, want)
	}
}

func TestRecoveryCommitAfterCleanReopen(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "recovery.db")
	p, err := OpenPager(PagerConfig{DBPath: dbPath})
	if err != nil {
		t.Fatal(err)
	}
	pageID, _ := p.AllocPage()
	p.UnpinPage(pageID)
	write := func(value string) {
		t.Helper()
		txID, err := p.BeginTx()
		if err != nil {
			t.Fatal(err)
		}
		if err := p.WritePage(txID, pageID, recoveryPageImage(t, pageID, value)); err != nil {
			t.Fatal(err)
		}
		if err := p.CommitTx(txID); err != nil {
			t.Fatal(err)
		}
	}
	write("before checkpoint")
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
	p, err = OpenPager(PagerConfig{DBPath: dbPath})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = p.wal.Close()
		_ = p.file.Close()
	})
	write("after checkpoint")
	// Leave only the WAL durable, as when a process exits before its next
	// checkpoint. New records must not reuse LSNs covered by the old one.
	if err := p.wal.Close(); err != nil {
		t.Fatal(err)
	}
	if err := p.file.Close(); err != nil {
		t.Fatal(err)
	}
	recovered, err := OpenPager(PagerConfig{DBPath: dbPath})
	if err != nil {
		t.Fatal(err)
	}
	defer recovered.Close()
	buf, err := recovered.ReadPage(pageID)
	if err != nil {
		t.Fatal(err)
	}
	defer recovered.UnpinPage(pageID)
	if got := string(WrapBTreePage(buf).GetLeafEntry(0).Value); got != "after checkpoint" {
		t.Fatalf("recovery restored %q, want acknowledged value after clean reopen", got)
	}
}

func TestRecoveryAppliesOnlyNewestEligibleImagePerPage(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "recovery.db")
	p, err := OpenPager(PagerConfig{DBPath: dbPath})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = p.wal.Close()
		_ = p.file.Close()
	})
	p.wal.SetNextLSN(10)
	if err := p.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	p.wal.SetNextLSN(8)
	image := func(txID TxID, pageID PageID, value string) WALRecord {
		return WALRecord{Type: WALRecordPageImage, TxID: txID, PageID: pageID, Data: recoveryPageImage(t, pageID, value)}
	}
	// The images interleave, so transaction and commit order differ from
	// the order in which the pages were written.
	for _, record := range []WALRecord{
		{Type: WALRecordBegin, TxID: 500},
		image(500, 3, "checkpointed"),
		{Type: WALRecordCommit, TxID: 500},
		{Type: WALRecordBegin, TxID: 100},
		image(100, 1, "old"),
		{Type: WALRecordBegin, TxID: 200},
		image(200, 1, "middle"),
		image(200, 2, "other"),
		image(100, 1, "latest"),
		{Type: WALRecordCommit, TxID: 100},
		{Type: WALRecordCommit, TxID: 200},
		{Type: WALRecordBegin, TxID: 300},
		image(300, 1, "aborted"),
		{Type: WALRecordCommit, TxID: 300},
		{Type: WALRecordAbort, TxID: 300},
		{Type: WALRecordBegin, TxID: 400},
		image(400, 1, "uncommitted"),
	} {
		if _, err := p.wal.AppendRecord(&record); err != nil {
			t.Fatal(err)
		}
	}
	r := io.NewSectionReader(p.wal.f, WALFileHdrSize, p.wal.writePos-WALFileHdrSize)
	plan, err := planWALReplay(r, make([]byte, WALRecHdrSize+DefaultPageSize), p.wal.version, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(plan.images) != 2 || plan.images[0].lsn != 15 || plan.images[1].lsn != 16 {
		t.Fatalf("replay images = %+v, want the two latest eligible images in WAL order", plan.images)
	}
	if err := p.wal.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := p.wal.Close(); err != nil {
		t.Fatal(err)
	}
	if err := p.file.Close(); err != nil {
		t.Fatal(err)
	}
	recovered, err := OpenPager(PagerConfig{DBPath: dbPath})
	if err != nil {
		t.Fatal(err)
	}
	defer recovered.Close()
	for pageID, want := range map[PageID]string{1: "latest", 2: "other"} {
		buf, err := recovered.readPageRaw(pageID)
		if err != nil {
			t.Fatal(err)
		}
		if got := string(WrapBTreePage(buf).GetLeafEntry(0).Value); got != want {
			t.Fatalf("page %d: got %q, want %q", pageID, got, want)
		}
	}
	if info, err := recovered.file.Stat(); err != nil || info.Size() != 3*DefaultPageSize {
		t.Fatalf("database should contain only the superblock and two replayed pages, got %v (%v)", info, err)
	}
	if recovered.sb.NextTxID != 501 || recovered.wal.NextLSN() != 25 {
		t.Fatalf("next transaction and LSN = %d and %d, want 501 and 25", recovered.sb.NextTxID, recovered.wal.NextLSN())
	}
}

func TestRecoveryTruncatesTornFirstRecord(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "recovery.db")
	p, err := OpenPager(PagerConfig{DBPath: dbPath})
	if err != nil {
		t.Fatal(err)
	}
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
	f, err := os.OpenFile(dbPath+".wal", os.O_WRONLY|os.O_APPEND, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write([]byte{byte(WALRecordBegin), 0}); err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	recovered, err := OpenPager(PagerConfig{DBPath: dbPath})
	if err != nil {
		t.Fatal(err)
	}
	defer recovered.Close()
	info, err := recovered.wal.f.Stat()
	if err != nil {
		t.Fatal(err)
	}
	if info.Size() != WALFileHdrSize {
		t.Fatalf("WAL size = %d, want %d after dropping the torn record", info.Size(), WALFileHdrSize)
	}
	if next := recovered.wal.NextLSN(); next != recovered.sb.CheckpointLSN+1 {
		t.Fatalf("next LSN = %d, want %d", next, recovered.sb.CheckpointLSN+1)
	}
}
