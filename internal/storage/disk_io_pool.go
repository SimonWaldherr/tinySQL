package storage

import (
	"bufio"
	"bytes"
	"compress/flate"
	"compress/gzip"
	"io"
	"sync"
)

// Fixed-size transport buffers and compression state may be reused across
// backends. Each operation owns its borrowed object until it has finished all
// I/O; returned buffers never back decoded table values. Pools are disposable
// under GC and do not change flush, fsync or atomic rename ordering.
var diskReaderPool = sync.Pool{New: func() any { return bufio.NewReaderSize(nil, 64*1024) }}
var diskWriterPool = sync.Pool{New: func() any { return bufio.NewWriterSize(io.Discard, 64*1024) }}
var diskGzipReaderPool = sync.Pool{New: func() any { return new(diskGzipReader) }}
var diskGzipWriterPool = sync.Pool{New: func() any { return gzip.NewWriter(io.Discard) }}

func borrowDiskReader(source io.Reader) *bufio.Reader {
	reader := diskReaderPool.Get().(*bufio.Reader)
	reader.Reset(source)
	return reader
}
func releaseDiskReader(reader *bufio.Reader) {
	reader.Reset(nil)
	diskReaderPool.Put(reader)
}
func borrowDiskWriter(target io.Writer) *bufio.Writer {
	writer := diskWriterPool.Get().(*bufio.Writer)
	writer.Reset(target)
	return writer
}
func releaseDiskWriter(writer *bufio.Writer) {
	writer.Reset(io.Discard)
	diskWriterPool.Put(writer)
}

type diskGzipReader struct {
	gzip.Reader
	idle bytes.Reader
}

var emptyGzipMember = [...]byte{
	0x1f, 0x8b, 8, 0, 0, 0, 0, 0, 0, 255, // gzip header
	3, 0, // empty DEFLATE block
	0, 0, 0, 0, 0, 0, 0, 0, // CRC32 and uncompressed size
}

func borrowDiskGzipReader(source flate.Reader) (*diskGzipReader, error) {
	reader := diskGzipReaderPool.Get().(*diskGzipReader)
	if err := reader.Reset(source); err != nil {
		return nil, err
	}
	return reader, nil
}

func releaseDiskGzipReader(reader *diskGzipReader) {
	_ = reader.Close()
	// Reset detaches both gzip and flate from the file or compressed
	// frame while retaining the decompressor's reusable buffers.
	reader.idle.Reset(emptyGzipMember[:])
	if err := reader.Reset(&reader.idle); err == nil {
		diskGzipReaderPool.Put(reader)
	}
}

func borrowDiskGzipWriter(target io.Writer) *gzip.Writer {
	writer := diskGzipWriterPool.Get().(*gzip.Writer)
	writer.Reset(target)
	return writer
}
func releaseDiskGzipWriter(writer *gzip.Writer) {
	// Detach the file or encryption buffer, including after a failed encode.
	// Close/Flush and their errors are handled by the owning operation first.
	writer.Reset(io.Discard)
	diskGzipWriterPool.Put(writer)
}

// finishCompressedRead makes gzip verify the trailer before decoded data is
// published. Decoders may finish before gzip reaches the end of the stream.
func finishCompressedRead(r io.Reader) error {
	if gz, ok := r.(*gzip.Reader); ok {
		_, err := io.Copy(io.Discard, gz)
		return err
	}
	return nil
}
