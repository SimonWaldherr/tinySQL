//go:build !js && !wasm && !baremetal

package tileartifact

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

// artifactImageBatch holds only the distinct images in the current batch.
// The on-disk index resolves IDs from all earlier batches.
type artifactImageBatch struct {
	batch        artifactRowBatch
	pending      map[[sha256.Size]byte]int
	pendingBytes int64
	written      int64
	lookup       storage.SequentialIndexBytesLookup
	lookupOpen   bool
}

func newArtifactImageBatch(batchSize int) (*artifactImageBatch, error) {
	batch, err := newArtifactRowBatch(batchSize, 2)
	if err != nil {
		return nil, err
	}
	return &artifactImageBatch{batch: batch, pending: make(map[[sha256.Size]byte]int, batchSize)}, nil
}

func (images *artifactImageBatch) tileID(db *storage.DB, data []byte) (string, error) {
	sum := sha256.Sum256(data)
	if index, ok := images.pending[sum]; ok {
		row := images.batch.rows[index]
		if !bytes.Equal(row[1].([]byte), data) {
			return "", fmt.Errorf("tile payload SHA-256 collision for %x", sum)
		}
		return row[0].(string), nil
	}

	var id [sha256.Size * 2]byte
	hex.Encode(id[:], sum[:])
	if images.written > 0 {
		if !images.lookupOpen {
			index, found, err := db.LocatePagedIndex("default", "images", "images_tile_id")
			if err != nil {
				return "", fmt.Errorf("locate imported image index: %w", err)
			}
			if !found {
				return "", errors.New("imported image index is missing")
			}
			images.lookup = index.NewSequentialBytesLookup(1, true)
			images.lookupOpen = true
		}
		var key [5 + len(id)]byte
		found, err := images.lookup.Lookup(storage.AppendCanonicalIndexText(key[:0], id[:]), func(stored []byte) error {
			if !bytes.Equal(stored, data) {
				return fmt.Errorf("tile payload SHA-256 collision for %s", id[:])
			}
			return nil
		})
		if err != nil {
			return "", fmt.Errorf("check imported tile image: %w", err)
		}
		if found {
			return string(id[:]), nil
		}
	}

	tileID := string(id[:])
	images.pending[sum] = len(images.batch.rows)
	row := images.batch.row()
	row[0], row[1] = tileID, images.batch.copyPayload(data)
	images.pendingBytes += int64(len(data))
	return tileID, nil
}

func (images *artifactImageBatch) flush(ctx context.Context, db *storage.DB, progress *artifactProgress) error {
	count := len(images.batch.rows)
	if count == 0 {
		if images.written == 0 {
			// Still discard the builder's compatibility snapshot for an empty source.
			db.DiscardCachedTable("default", "images")
		}
		return nil
	}
	// Appending images may split either tree at the root. Resolve fresh
	// roots on the next lookup.
	images.closeLookup()
	if err := images.batch.flush(ctx, db, "images", nil, nil); err != nil {
		return err
	}
	images.written += int64(count)
	progress.bytesWritten += images.pendingBytes
	images.pendingBytes = 0
	clear(images.pending)
	return nil
}

func (images *artifactImageBatch) closeLookup() {
	if images.lookupOpen {
		images.lookup.Close()
		images.lookup = storage.SequentialIndexBytesLookup{}
		images.lookupOpen = false
	}
}
