package storage

import (
	"errors"
	"os"

	"github.com/SimonWaldherr/tinySQL/internal/storage/pager"
)

// CreatePagedArtifact reserves a new private directory and opens a packed
// paged_index writer for bulk imports. Its parent must already exist.
// The build omits the WAL. Never serve it in place. On any failure discard
// the private build. Close and validate the result before publishing it.
// Use Put for indexed empty tables, DiscardCachedTable to relinquish their
// compatibility snapshots, then AppendRowsFast for bounded batches.
func (cfg StorageConfig) CreatePagedArtifact() (*DB, error) {
	if cfg.Mode != ModePagedIndex || cfg.ReadOnly || cfg.Path == "" {
		return nil, errors.New("expected a writable paged_index configuration with a new directory")
	}
	if err := os.Mkdir(cfg.Path, 0700); err != nil {
		return nil, err
	}
	return openDB(cfg, pager.DefaultPageSize)
}
