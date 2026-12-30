// The row-block table file layout (StorageConfig.RowBlockFiles).
//
// The classic table file is ONE gob message holding the whole diskTable. The
// encoder builds that message completely in memory before it writes a byte
// (peak RAM of a few times the table), on one core, and encoding/gob refuses
// messages of 8 GiB or more in both directions, so a table that grows past that
// can neither be saved nor loaded.
//
// The row-block layout keeps every row out of any single message:
//
//	magic    8 bytes   "\x00TSQLRB1"; no gob stream starts with a zero byte
//	flags    1 byte    bit 0: header and blocks are gzip-compressed; unknown
//	                   bits make the file unreadable (it comes from a newer writer)
//	header   frame     gob(diskRowBlockHeader): everything but the rows (schema,
//	                   secondary indexes, FTS/ANN images, statistics) plus the
//	                   number of rows of each block
//	block 0  frame     gob(diskRowBlock): an independent gob stream, about
//	...                rowBlockTargetBytes of rows
//	block n-1 frame
//
// A frame is  uint64 payload length (LE) | uint32 checksum (LE) | payload. The
// checksum is CRC-32C over a binding followed by the payload: for the header the
// magic and flags byte, for block i the header's checksum and the index i. A
// damaged byte anywhere is caught by its own frame; blocks that were reordered
// or taken from another version of the file (a different header) fail their
// binding even though each is intact. Blocks are encoded by up to GOMAXPROCS
// workers into ordered buffers and written in order, so the bytes of the row
// blocks do not depend on the worker count; they are decoded in parallel on
// load. The block boundaries depend only on the rows (an estimate of their
// bytes, and a cap on the rows per block), never on the workers.
//
// The bounds hold for the ROWS. The header is still one gob message and holds
// the secondary indexes and, unless StorageConfig.SkipSearchIndexPersistence is
// set, the FTS/ANN images, so for a table whose images are large the 8 GiB
// message limit and the whole-message memory of the save apply to the header (and
// a table in the classic layout that already crossed the limit cannot be loaded
// to be converted: switch the layout on before the table gets there).
//
// Files in this layout cannot be read by binaries that predate it: they fail on
// the leading zero byte. Readers of this version accept both layouts and pick
// by the magic, whatever the configuration says.
package storage

import (
	"bytes"
	"encoding/binary"
	"encoding/gob"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"sync"
	"sync/atomic"

	"github.com/SimonWaldherr/tinySQL/internal/bson"
	"github.com/SimonWaldherr/tinySQL/internal/resources"
)

var rowBlockMagic = [8]byte{0, 'T', 'S', 'Q', 'L', 'R', 'B', '1'}

const rowBlockFlagGzip = 1

// Reuse ordinary payloads within one file operation. An unusually large
// frame (for example one wide BLOB row) must not grow the working buffers
// for all the remaining blocks.
const maxReusableFrameBytes = 64 << 20

// rowBlockTargetBytes is the estimated size of the rows of one block, and
// rowBlockWorkers the number of encode/decode workers. Variables so that tests
// can force many tiny blocks and fixed worker counts.
var (
	// Leave room for GOB's per-cell type descriptors. Large GOB messages
	// require a growing decode buffer in addition to the verified frame
	// and decoded rows. Each worker may also retain a second frame.
	rowBlockTargetBytes = 2 << 20
	// rowBlockMaxRows caps the rows of one block whatever their estimated size,
	// so that a table of rows the estimate undervalues cannot put its whole
	// content into one message.
	rowBlockMaxRows = 1 << 18
	rowBlockWorkers = func() int {
		return rowBlockWorkerCount(resources.Workers(), resources.MemoryLimit())
	}
)

// Older files commonly have 32 MiB blocks. Keep the concurrency budget
// independent of the current writer's target so loading such a file still
// reserves headroom for GOB scratch, concurrent frames and the table.
func rowBlockWorkerCount(cpus int, limit int64) int {
	const bytesPerWorker = 256 << 20
	return int(max(1, min(int64(cpus), limit/bytesPerWorker)))
}

var crc32cTable = crc32.MakeTable(crc32.Castagnoli)

// diskRowBlockHeader is the header frame's content: the table without its rows.
type diskRowBlockHeader struct {
	Table     diskTable // Rows is always nil
	BlockRows []int
}

// diskRowBlock is one block frame's content.
type diskRowBlock struct {
	Rows [][]any
}

// Each worker owns a gob encoder so its message buffer can be reused for the
// next block. Each block on disk must still be a complete, independent stream.
type rowBlockEncoder struct {
	buf   bytes.Buffer
	enc   *gob.Encoder
	types []byte
}

// The first Encode sends descriptors for diskRowBlock and its slices, then
// the value. The second sends only that value. Keep the complete descriptor
// messages without parsing type IDs. If the two values differ, fall back
// to constructing a fresh encoder per block.
func (e *rowBlockEncoder) init() {
	e.enc = gob.NewEncoder(&e.buf)
	if e.enc.Encode(diskRowBlock{}) != nil {
		return
	}
	n := e.buf.Len()
	if e.enc.Encode(diskRowBlock{}) != nil {
		return
	}
	b := e.buf.Bytes()
	if prefix, ok := bytes.CutSuffix(b[:n], b[n:]); ok && n < len(b) {
		e.types = prefix
	}
}

// Basic gob values need no additional type descriptors. A nested type sent
// in one block would otherwise be missing from a later block. Keep oversized
// single rows out of the reusable encoder as well.
func reusableRowBlock(rows [][]any) bool {
	if len(rows) < 2 {
		return false
	}
	for _, row := range rows {
		for _, v := range row {
			switch v.(type) {
			case nil, bool, string, []byte, int, int8, int16, int32, int64,
				uint, uint8, uint16, uint32, uint64, float32, float64:
			default:
				return false
			}
		}
	}
	return true
}

func (e *rowBlockEncoder) encode(block diskRowBlock, reuse []byte) ([]byte, error) {
	if !reusableRowBlock(block.Rows) {
		return encodeFramePayloadInto(block, false, reuse)
	}
	if e.enc == nil {
		e.init()
	}
	if len(e.types) == 0 {
		return encodeFramePayloadInto(block, false, reuse)
	}
	e.buf = *bytes.NewBuffer(reuse[:0])
	_, _ = e.buf.Write(e.types)
	err := e.enc.Encode(block)
	payload := e.buf.Bytes()
	// The writer now owns this payload. Keep only the encoder's scratch,
	// and drop even that when a frame exceeded the reuse limit.
	e.buf = bytes.Buffer{}
	if err != nil || len(payload) > maxReusableFrameBytes {
		*e = rowBlockEncoder{}
	}
	return payload, err
}

// estimateRowBytes is a cheap, deterministic estimate of a row's encoded size,
// used only to choose block boundaries.
func estimateRowBytes(row []any) int {
	n := 8
	for _, v := range row {
		n += estimateCellBytes(v, 0)
	}
	return n
}

// estimateCellBytes estimates one cell. Nested values (a []any or map[string]any
// cell) are walked to a bounded depth, so a row that holds a large nested value
// is not taken for a small one; the walk is deterministic (a sum), whatever the
// map iteration order.
func estimateCellBytes(v any, depth int) int {
	switch x := v.(type) {
	case nil:
		return 1
	case bson.Value:
		return len(x.Raw) + 9
	case string:
		return len(x) + 2
	case []float64:
		return 8*len(x) + 4
	case []byte:
		return len(x) + 2
	case []any:
		n := 8
		if depth >= 4 {
			return n + 64
		}
		for _, e := range x {
			n += estimateCellBytes(e, depth+1)
		}
		return n
	case map[string]any:
		n := 8
		if depth >= 4 {
			return n + 64
		}
		for k, e := range x {
			n += len(k) + 2 + estimateCellBytes(e, depth+1)
		}
		return n
	default:
		return 9
	}
}

type rowSpan struct{ start, end int }

// splitRowBlocks cuts rows into runs of about target estimated bytes, at least
// one row and at most rowBlockMaxRows rows each.
func splitRowBlocks(rows [][]any, target int) []rowSpan {
	return splitRowBlocksBounded(rows, target, rowBlockMaxRows)
}

func splitRowBlocksBounded(rows [][]any, target, maxRows int) []rowSpan {
	var spans []rowSpan
	start, acc := 0, 0
	for i, r := range rows {
		// Start a new block before a wide row would spill past the
		// target. An oversized row then occupies a block of its own.
		size := estimateRowBytes(r)
		if i > start && size > target-acc {
			spans = append(spans, rowSpan{start, i})
			start, acc = i, 0
		}
		acc += size
		if acc >= target || i+1-start >= maxRows {
			spans = append(spans, rowSpan{start, i + 1})
			start, acc = i+1, 0
		}
	}
	if start < len(rows) {
		spans = append(spans, rowSpan{start, len(rows)})
	}
	return spans
}

// encodeFramePayload gob-encodes v, gzip-compressed when asked.
func encodeFramePayload(v any, compress bool) ([]byte, error) {
	return encodeFramePayloadInto(v, compress, nil)
}

func encodeFramePayloadInto(v any, compress bool, reuse []byte) ([]byte, error) {
	buf := bytes.NewBuffer(reuse[:0])
	if !compress {
		if err := gob.NewEncoder(buf).Encode(v); err != nil {
			return nil, err
		}
		return buf.Bytes(), nil
	}
	gz := borrowDiskGzipWriter(buf)
	defer releaseDiskGzipWriter(gz)
	if err := gob.NewEncoder(gz).Encode(v); err != nil {
		_ = gz.Close()
		return nil, err
	}
	if err := gz.Close(); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func reusableFramePayload(payload []byte) []byte {
	if cap(payload) > maxReusableFrameBytes {
		return nil
	}
	return payload[:0]
}

// frameChecksum is the CRC-32C of binding followed by payload.
func frameChecksum(binding, payload []byte) uint32 {
	return crc32.Update(crc32.Checksum(binding, crc32cTable), crc32cTable, payload)
}

// blockBinding is the binding of block idx: the header frame's checksum and the
// block's position, so a block cannot be moved or taken from another file.
func blockBinding(headerCRC uint32, idx int) []byte {
	var b [12]byte
	binary.LittleEndian.PutUint32(b[0:4], headerCRC)
	binary.LittleEndian.PutUint64(b[4:12], uint64(idx))
	return b[:]
}

// writeFrame writes one frame whose checksum covers binding and payload, and
// returns that checksum.
func writeFrame(w io.Writer, binding, payload []byte) (uint32, error) {
	var head [12]byte
	crc := frameChecksum(binding, payload)
	binary.LittleEndian.PutUint64(head[0:8], uint64(len(payload)))
	binary.LittleEndian.PutUint32(head[8:12], crc)
	if _, err := w.Write(head[:]); err != nil {
		return 0, err
	}
	_, err := w.Write(payload)
	return crc, err
}

// writeRowBlocks writes dt to tmp in the row-block layout and makes it durable.
// dt holds the table's original rows. On error tmp is removed.
func (c tableFileConfig) writeRowBlocks(tmp string, dt diskTable) error {
	f, err := os.Create(tmp)
	if err != nil {
		return err
	}
	durable := false
	defer func() {
		if !durable {
			_ = f.Close()
			_ = os.Remove(tmp)
		}
	}()
	target, err := testFileTarget(f, tmp)
	if err != nil {
		return err
	}
	bw := borrowDiskWriter(target)
	defer releaseDiskWriter(bw)

	spans := splitRowBlocks(dt.Rows, rowBlockTargetBytes)
	rows := dt.Rows
	hdr := diskRowBlockHeader{Table: dt, BlockRows: make([]int, len(spans))}
	hdr.Table.Rows = nil
	for i, s := range spans {
		hdr.BlockRows[i] = s.end - s.start
	}
	flags := byte(0)
	if c.gzip {
		flags = rowBlockFlagGzip
	}
	prefix := append(append([]byte(nil), rowBlockMagic[:]...), flags)
	if _, err = bw.Write(prefix); err != nil {
		return err
	}
	payload, err := encodeFramePayload(hdr, c.gzip)
	if err != nil {
		return fmt.Errorf("encode table header: %w", err)
	}
	headerCRC, err := writeFrame(bw, prefix, payload)
	if err != nil {
		return err
	}

	hasJSON := hasDiskJSONColumns(dt.Cols)
	prepareBlock := func(i int) [][]any {
		block := rows[spans[i].start:spans[i].end]
		if hasJSON {
			block = diskRowsFromTable(dt.Cols, block)
		}
		return block
	}
	workers := min(rowBlockWorkers(), len(spans))
	encodeBlock := func(enc *rowBlockEncoder, block [][]any, buffer []byte) ([]byte, error) {
		if !c.gzip && len(spans) > workers {
			return enc.encode(diskRowBlock{Rows: block}, buffer)
		}
		return encodeFramePayloadInto(diskRowBlock{Rows: block}, c.gzip, buffer)
	}
	if workers <= 1 {
		var buffer []byte
		var enc rowBlockEncoder
		for i := range spans {
			p, e := encodeBlock(&enc, prepareBlock(i), buffer)
			if e != nil {
				return fmt.Errorf("encode row block %d: %w", i, e)
			}
			if _, err = writeFrame(bw, blockBinding(headerCRC, i), p); err != nil {
				return err
			}
			buffer = reusableFramePayload(p)
		}
	} else if err = writeBlocksParallel(bw, headerCRC, len(spans), workers, prepareBlock, encodeBlock); err != nil {
		return err
	}

	if err = bw.Flush(); err != nil {
		return err
	}
	if err = f.Sync(); err != nil {
		return err
	}
	if err = f.Close(); err != nil {
		return err
	}
	durable = true
	return nil
}

type blockResult struct {
	payload []byte
	err     error
}

// writeBlocksParallel prepares and writes blocks in order on the caller's
// goroutine, keeping custom JSON marshaling and its panics there. Workers
// encode at most 2*workers blocks ahead and finish before the call unwinds.
func writeBlocksParallel(w io.Writer, headerCRC uint32, n, workers int, prepare func(int) [][]any, encode func(*rowBlockEncoder, [][]any, []byte) ([]byte, error)) error {
	type encodeJob struct {
		idx    int
		rows   [][]any
		buffer []byte
	}
	window := min(n, 2*workers)
	results := make([]chan blockResult, window)
	buffers := make([][]byte, window)
	for i := range results {
		results[i] = make(chan blockResult, 1)
	}
	jobs := make(chan encodeJob)
	var wg sync.WaitGroup
	for k := 0; k < workers; k++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			var enc rowBlockEncoder
			for job := range jobs {
				p, err := encode(&enc, job.rows, job.buffer)
				results[job.idx%window] <- blockResult{p, err}
			}
		}()
	}
	defer func() {
		close(jobs)
		// Each submitted job owns a buffered result slot, including on error.
		wg.Wait()
	}()
	var pending encodeJob
	prepared := false
	for next, written := 0, 0; written < n; {
		var submit chan<- encodeJob
		var result <-chan blockResult
		if next < n && next-written < window {
			if !prepared {
				slot := next % window
				pending = encodeJob{idx: next, rows: prepare(next), buffer: buffers[slot]}
				buffers[slot] = nil
				prepared = true
			}
			submit = jobs
		}
		if written < next {
			result = results[written%window]
		}
		select {
		case submit <- pending:
			next++
			pending = encodeJob{}
			prepared = false
		case res := <-result:
			if res.err != nil {
				return fmt.Errorf("encode row block %d: %w", written, res.err)
			}
			if _, err := writeFrame(w, blockBinding(headerCRC, written), res.payload); err != nil {
				return err
			}
			buffers[written%window] = reusableFramePayload(res.payload)
			written++
		}
	}
	return nil
}

// ──── reading ───────────────────────────────────────────────────────────

var errRowBlockCorrupt = errors.New("row-block table file is corrupt or truncated")

// hasRowBlockMagic reports whether the first bytes are the row-block magic.
func hasRowBlockMagic(b []byte) bool {
	return len(b) >= len(rowBlockMagic) && bytes.Equal(b[:len(rowBlockMagic)], rowBlockMagic[:])
}

// readFrame reads one frame and verifies its checksum against binding.
func readFrame(r io.Reader, binding []byte) ([]byte, uint32, error) {
	return readFrameInto(r, binding, nil)
}

// readFrameInto can reuse the previous payload buffer. Larger frames grow as
// bytes arrive so a corrupt length cannot make a short file allocate gigabytes.
func readFrameInto(r io.Reader, binding, reuse []byte) ([]byte, uint32, error) {
	var head [12]byte
	if _, err := io.ReadFull(r, head[:]); err != nil {
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			return nil, 0, fmt.Errorf("%w: missing frame", errRowBlockCorrupt)
		}
		return nil, 0, err
	}
	n := binary.LittleEndian.Uint64(head[0:8])
	want := binary.LittleEndian.Uint32(head[8:12])
	if n > 1<<40 {
		return nil, 0, fmt.Errorf("%w: implausible frame length %d", errRowBlockCorrupt, n)
	}
	var payload []byte
	if n <= maxReusableFrameBytes {
		// Buffer.ReadFrom can grow a filled buffer before the final EOF probe.
		if n <= uint64(cap(reuse)) {
			payload = reuse[:int(n)]
		} else {
			// Small differences in GOB integer widths or compression
			// should not force another multi-megabyte allocation.
			size := int(n)
			capacity := size
			if size >= 64<<10 {
				const unit = 8 << 10
				capacity = (size + unit - 1) &^ (unit - 1)
			}
			payload = make([]byte, size, capacity)
		}
		if read, err := io.ReadFull(r, payload); err != nil {
			if err == io.EOF || err == io.ErrUnexpectedEOF {
				return nil, 0, fmt.Errorf("%w: frame cut short (%d of %d bytes)", errRowBlockCorrupt, read, n)
			}
			return nil, 0, err
		}
	} else {
		var buf bytes.Buffer
		buf.Grow(maxReusableFrameBytes)
		if _, err := buf.ReadFrom(io.LimitReader(r, int64(n))); err != nil {
			return nil, 0, err
		}
		if uint64(buf.Len()) != n {
			return nil, 0, fmt.Errorf("%w: frame cut short (%d of %d bytes)", errRowBlockCorrupt, buf.Len(), n)
		}
		payload = buf.Bytes()
	}
	if frameChecksum(binding, payload) != want {
		return nil, 0, fmt.Errorf("%w: checksum mismatch", errRowBlockCorrupt)
	}
	return payload, want, nil
}

func decodeFramePayload(payload []byte, compressed bool, v any) error {
	source := bytes.NewReader(payload)
	var r io.Reader = source
	if compressed {
		gr, err := borrowDiskGzipReader(source)
		if err != nil {
			return err
		}
		defer releaseDiskGzipReader(gr)
		r = &gr.Reader
	}
	if err := gob.NewDecoder(r).Decode(v); err != nil {
		return err
	}
	return finishCompressedRead(r)
}

// decodeRowBlockFile reads a whole row-block file, magic included, from r.
func decodeRowBlockFile(r io.Reader) (diskTable, error) {
	var prefix [9]byte
	if _, err := io.ReadFull(r, prefix[:]); err != nil {
		return diskTable{}, fmt.Errorf("%w: %v", errRowBlockCorrupt, err)
	}
	if !hasRowBlockMagic(prefix[:]) {
		return diskTable{}, errors.New("not a row-block table file")
	}
	if prefix[8]&^byte(rowBlockFlagGzip) != 0 {
		return diskTable{}, fmt.Errorf("%w: unknown flags %#x (written by a newer version?)", errRowBlockCorrupt, prefix[8])
	}
	compressed := prefix[8]&rowBlockFlagGzip != 0

	payload, headerCRC, err := readFrame(r, prefix[:])
	if err != nil {
		return diskTable{}, err
	}
	var hdr diskRowBlockHeader
	if err := decodeFramePayload(payload, compressed, &hdr); err != nil {
		return diskTable{}, fmt.Errorf("%w: header: %v", errRowBlockCorrupt, err)
	}
	if len(hdr.Table.Rows) != 0 {
		return diskTable{}, fmt.Errorf("%w: table header contains rows", errRowBlockCorrupt)
	}
	offsets := make([]int, len(hdr.BlockRows)+1)
	for i, n := range hdr.BlockRows {
		if n <= 0 || offsets[i]+n < offsets[i] {
			return diskTable{}, fmt.Errorf("%w: bad block row count", errRowBlockCorrupt)
		}
		offsets[i+1] = offsets[i] + n
	}
	total := offsets[len(hdr.BlockRows)]
	var rows [][]any
	if total > 0 {
		// The header's counts are trusted only as far as the blocks confirm
		// them; a corrupt header is caught by its checksum first.
		rows = make([][]any, total)
	}

	decodeAt := func(idx int, data []byte) error {
		// Decode into the final row headers. Clip capacity at the next
		// block so a bad count cannot overwrite another worker's range.
		start, end := offsets[idx], offsets[idx+1]
		blk := diskRowBlock{Rows: rows[start:start:end]}
		if err := decodeFramePayload(data, compressed, &blk); err != nil {
			return fmt.Errorf("%w: block %d: %v", errRowBlockCorrupt, idx, err)
		}
		if len(blk.Rows) != hdr.BlockRows[idx] {
			return fmt.Errorf("%w: block %d holds %d rows, header says %d", errRowBlockCorrupt, idx, len(blk.Rows), hdr.BlockRows[idx])
		}
		if &blk.Rows[0] != &rows[start] {
			copy(rows[start:end], blk.Rows)
		}
		return nil
	}
	workers := min(rowBlockWorkers(), len(hdr.BlockRows))
	if workers <= 1 {
		// A single worker can reuse the same frame immediately, without
		// queuing a spare read buffer or handing work to another goroutine.
		var buffer []byte
		for i := range hdr.BlockRows {
			data, _, err := readFrameInto(r, blockBinding(headerCRC, i), buffer)
			if err != nil {
				return diskTable{}, fmt.Errorf("block %d of %d: %w", i, len(hdr.BlockRows), err)
			}
			if err := decodeAt(i, data); err != nil {
				return diskTable{}, err
			}
			buffer = reusableFramePayload(data)
		}
	} else if err := readBlocksParallel(r, headerCRC, len(hdr.BlockRows), workers, decodeAt); err != nil {
		return diskTable{}, err
	}
	var extra [1]byte
	if _, err := io.ReadFull(r, extra[:]); err == nil {
		return diskTable{}, fmt.Errorf("%w: data after the last block", errRowBlockCorrupt)
	} else if err != io.EOF {
		return diskTable{}, fmt.Errorf("check end of row-block file: %w", err)
	}
	dt := hdr.Table
	dt.Rows = rows
	return dt, nil
}

func readBlocksParallel(r io.Reader, headerCRC uint32, blocks, workers int, decodeAt func(int, []byte) error) error {
	var (
		wg      sync.WaitGroup
		failed  atomic.Pointer[error]
		buffers = make(chan []byte, min(workers+1, blocks))
		jobs    = make(chan blockJob)
		fail    = func(err error) { failed.CompareAndSwap(nil, &err) }
	)
	// Each worker owns its payload through decoding, with one spare for the
	// reader to fill while workers are busy. Decoded rows own their values.
	for i := 0; i < cap(buffers); i++ {
		buffers <- nil
	}
	for k := 0; k < workers; k++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := range jobs {
				if failed.Load() == nil {
					if err := decodeAt(j.idx, j.data); err != nil {
						fail(err)
					}
				}
				buffers <- reusableFramePayload(j.data)
			}
		}()
	}
	var readErr error
	for i := range blocks {
		if failed.Load() != nil {
			break
		}
		data, _, err := readFrameInto(r, blockBinding(headerCRC, i), <-buffers)
		if err != nil {
			readErr = fmt.Errorf("block %d of %d: %w", i, blocks, err)
			break
		}
		jobs <- blockJob{idx: i, data: data}
	}
	close(jobs)
	wg.Wait()
	if readErr != nil {
		return readErr
	}
	if e := failed.Load(); e != nil {
		return *e
	}
	return nil
}

// blockJob is one frame payload waiting for a decode worker.
type blockJob struct {
	idx  int
	data []byte
}
