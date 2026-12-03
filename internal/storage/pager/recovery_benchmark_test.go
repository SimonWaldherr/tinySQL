package pager

import (
	"bytes"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"
)

func BenchmarkRecoverTileTable(b *testing.B) {
	fixture := rebuildTileFixture(4096)
	dir := b.TempDir()
	src := filepath.Join(dir, "source.pages")
	pb, err := NewPageBackend(PageBackendConfig{Path: src, MaxCacheBytes: 4 << 20})
	if err != nil {
		b.Fatal(err)
	}
	if err := pb.Sync(); err != nil {
		b.Fatal(err)
	}
	if err := pb.SaveTable("default", fixture); err != nil {
		b.Fatal(err)
	}
	// Leave the committed tile pages in the WAL.
	if err := errors.Join(pb.pager.wal.Close(), pb.pager.file.Close()); err != nil {
		b.Fatal(err)
	}
	base, err := os.ReadFile(src)
	if err != nil {
		b.Fatal(err)
	}
	info, err := os.Stat(src + ".wal")
	if err != nil {
		b.Fatal(err)
	}

	target := filepath.Join(dir, "recover.pages")
	b.ReportAllocs()
	for b.Loop() {
		b.StopTimer()
		if err := os.WriteFile(target, base, 0o600); err != nil {
			b.Fatal(err)
		}
		if err := copyRecoveryFixture(src+".wal", target+".wal"); err != nil {
			b.Fatal(err)
		}
		b.StartTimer()
		reopened, err := NewPageBackend(PageBackendConfig{Path: target, MaxCacheBytes: 4 << 20})
		if err != nil {
			b.Fatal(err)
		}
		b.StopTimer()
		last := len(fixture.Rows) - 1
		rows, found, err := reopened.LookupIndexRows("default", fixture.Name, "images_id", fixture.Indexes[0].Entries[last].Key)
		if err != nil || !found || len(rows) != 1 || !bytes.Equal(rows[0][1].([]byte), fixture.Rows[last][1].([]byte)) {
			b.Fatalf("recovered tile: found=%t rows=%d err=%v", found, len(rows), err)
		}
		if err := reopened.Close(); err != nil {
			b.Fatal(err)
		}
		if err := errors.Join(os.Remove(target), os.Remove(target+".wal")); err != nil {
			b.Fatal(err)
		}
		b.StartTimer()
	}
	b.ReportMetric(float64(info.Size()), "wal-B")
}

func copyRecoveryFixture(src, target string) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()
	out, err := os.Create(target)
	if err != nil {
		return err
	}
	_, err = io.Copy(out, in)
	return errors.Join(err, out.Close())
}
