package storage

import (
	"bufio"
	"encoding/gob"
	"fmt"
	"io"
	"os"
)

// walRecordDecoder reads consecutive Gob streams in one AdvancedWAL file.
// A reopened writer starts a fresh Gob encoder at the end of its WAL, so
// the new stream starts with its own type declarations. The byte counter
// tracks logical read offsets independently of the buffer's read-ahead.
type walRecordDecoder struct {
	file   *os.File
	reader *bufio.Reader
	gob    *gob.Decoder
	offset int64
	hitEOF bool
}

func (w *AdvancedWAL) newRecordDecoder(file *os.File) *walRecordDecoder {
	bufferSize := 4096
	// Coalesce reads during larger WAL scans. The byte count only sizes
	// the buffer and never limits the range the decoder can read.
	if w.bytes != nil && w.bytes.n >= 128<<10 {
		bufferSize = 32 << 10
	}
	d := &walRecordDecoder{file: file, reader: bufio.NewReaderSize(file, bufferSize)}
	d.gob = gob.NewDecoder(d)
	return d
}

func (d *walRecordDecoder) Read(p []byte) (int, error) {
	n, err := d.reader.Read(p)
	d.offset += int64(n)
	d.hitEOF = d.hitEOF || err == io.EOF
	return n, err
}

func (d *walRecordDecoder) ReadByte() (byte, error) {
	b, err := d.reader.ReadByte()
	if err == nil {
		d.offset++
	}
	d.hitEOF = d.hitEOF || err == io.EOF
	return b, err
}

func (d *walRecordDecoder) decode(record *WALRecord) error {
	start := d.offset
	err := d.decodeValue(record)
	// Gob does not export its duplicate type error. Retry only when the
	// previous stream already defined the type at this record boundary.
	if err == nil || start == 0 || err.Error() != "gob: duplicate type received" {
		return err
	}
	if _, seekErr := d.file.Seek(start, io.SeekStart); seekErr != nil {
		return fmt.Errorf("restart WAL Gob stream at offset %d: %w", start, seekErr)
	}
	d.offset = start
	d.reader.Reset(d.file)
	d.gob = gob.NewDecoder(d)
	retryErr := d.decodeValue(record)
	if retryErr == nil || d.incompleteTail(start, retryErr) {
		return retryErr
	}
	return fmt.Errorf("restart WAL Gob stream at offset %d: %w; retry: %v", start, err, retryErr)
}

func (d *walRecordDecoder) decodeValue(record *WALRecord) error {
	d.hitEOF = false
	// Gob leaves absent fields and reused slice contents intact.
	*record = WALRecord{}
	return d.gob.Decode(record)
}

func (d *walRecordDecoder) incompleteTail(start int64, err error) bool {
	// EOF inside a completely read Gob message indicates malformed data.
	// Check that the underlying file actually ran out of bytes while decoding.
	return err == io.ErrUnexpectedEOF && d.hitEOF && d.offset > start
}
