//go:build !js && !wasm && !baremetal

package importer

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"

	"github.com/SimonWaldherr/tinySQL/internal/errutil"
)

func checkArchiveSize(path string, opts *ImportOptions) error {
	if opts.MaxInputBytes <= 0 {
		return nil
	}
	info, err := os.Stat(path)
	if err != nil {
		return err
	}
	if info.Size() > opts.MaxInputBytes {
		return ErrInputTooLarge
	}
	return nil
}

// Both SQLite formats need random access. Limit the upload while spooling,
// before opening the temporary file for page reads.
func importArchiveReader(ctx context.Context, src io.Reader, opts *ImportOptions, ext string, read func(string) (*ImportResult, error)) (out *ImportResult, err error) {
	tmp, err := os.CreateTemp("", "tinysql-*."+ext)
	if err != nil {
		return nil, fmt.Errorf("create temporary %s file: %w", ext, err)
	}
	path := tmp.Name()
	defer func() {
		if cleanupErr := os.Remove(path); cleanupErr != nil {
			err = errors.Join(err, fmt.Errorf("remove temporary %s file: %w", ext, cleanupErr))
		}
	}()
	if _, err := io.Copy(tmp, limitInput(ctx, src, opts)); err != nil {
		err = fmt.Errorf("write temporary %s file: %w", ext, err)
		errutil.Close(tmp, &err, "close temporary archive")
		return nil, err
	}
	if err := tmp.Close(); err != nil {
		return nil, fmt.Errorf("close temporary %s file: %w", ext, err)
	}
	return read(path)
}
