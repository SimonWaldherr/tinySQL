// Package tileartifact builds, validates and reads immutable tile datasets.
package tileartifact

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"hash"
	"io"
	"os"
	"path/filepath"
	"sort"

	"github.com/SimonWaldherr/tinySQL/internal/errutil"
)

const mbtilesArtifactFormatVersion = 1

// ErrMBTilesArtifactSQLiteUnavailable reports that importing an MBTiles SQLite
// source needs the optional SQLite importer build tag. Opening an already
// published tinySQL artifact does not need SQLite on supported native targets.
var ErrMBTilesArtifactSQLiteUnavailable = errors.New("MBTiles artifact import requires -tags=sqliteimport and a registered SQLite driver")

var ErrTileArtifactImportUnavailable = errors.New("tile artifact import requires a native builder")

func hashMetadata(h io.Writer, name, value string) {
	var b [4]byte
	binary.BigEndian.PutUint32(b[:], uint32(len(name)))
	_, _ = h.Write(b[:])
	_, _ = io.WriteString(h, name)
	binary.BigEndian.PutUint32(b[:], uint32(len(value)))
	_, _ = h.Write(b[:])
	_, _ = io.WriteString(h, value)
}

// artifactTileDigest reuses its coordinate and length header across a scan.
type artifactTileDigest struct {
	hash   hash.Hash
	header [32]byte
}

func newArtifactTileDigest() *artifactTileDigest {
	return &artifactTileDigest{hash: sha256.New()}
}

func (d *artifactTileDigest) add(z, x, y int, data []byte) {
	binary.BigEndian.PutUint64(d.header[0:8], uint64(int64(z)))
	binary.BigEndian.PutUint64(d.header[8:16], uint64(int64(x)))
	binary.BigEndian.PutUint64(d.header[16:24], uint64(int64(y)))
	binary.BigEndian.PutUint64(d.header[24:32], uint64(len(data)))
	_, _ = d.hash.Write(d.header[:])
	_, _ = d.hash.Write(data)
}

func (d *artifactTileDigest) sumHex() string {
	return hex.EncodeToString(d.hash.Sum(nil))
}

func validateTileCoordinate(z, x, y int) error {
	if z < 0 || z > 30 {
		return fmt.Errorf("invalid MBTiles zoom %d", z)
	}
	limit := 1 << z
	if x < 0 || y < 0 || x >= limit || y >= limit {
		return fmt.Errorf("invalid TMS tile coordinate z=%d x=%d y=%d", z, x, y)
	}
	return nil
}

func artifactDataFileNames(root string) ([]string, error) {
	var names []string
	err := walkArtifactDataTree(root, func(name string, info os.FileInfo) error {
		if info.Mode().IsRegular() {
			names = append(names, name)
		}
		return nil
	})
	sort.Strings(names)
	return names, err
}

func walkArtifactDataTree(root string, visit func(string, os.FileInfo) error) error {
	for _, dir := range []string{"database", "indexes"} {
		if err := filepath.Walk(filepath.Join(root, dir), func(path string, info os.FileInfo, err error) error {
			if err != nil {
				return err
			}
			if info.IsDir() || info.Mode().IsRegular() {
				name, err := filepath.Rel(root, path)
				if err != nil {
					return err
				}
				return visit(filepath.ToSlash(name), info)
			}
			return nil
		}); err != nil {
			return fmt.Errorf("list artifact %s files: %w", dir, err)
		}
	}
	return nil
}

const artifactChecksumBufferSize = 32 << 10

func checksumFileContext(ctx context.Context, path string, buffer []byte) (sum string, err error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer errutil.Close(f, &err, "close checksum source")
	return checksumOpenFileContext(ctx, f, buffer)
}

func checksumOpenFileContext(ctx context.Context, f *os.File, buffer []byte) (string, error) {
	h := sha256.New()
	if _, err := io.CopyBuffer(h, artifactChecksumReader{ctx, f}, buffer); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

type artifactChecksumReader struct {
	ctx context.Context
	f   *os.File
}

func (r artifactChecksumReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.f.Read(p)
}
