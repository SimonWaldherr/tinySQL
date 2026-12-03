package pager

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"sync"

	"github.com/golang/snappy"
)

// ───────────────────────────────────────────────────────────────────────────
// WAL file format
// ───────────────────────────────────────────────────────────────────────────
//
// The WAL is an append-only file of physical page images. Version 1 stores
// raw images. Version 2 also supports Snappy blocks of full page images.
//
// WAL file header (first 32 bytes):
//   [0:8]   Magic       "TNSQWAL\x00"
//   [8:12]  Version     uint32 LE
//   [12:16] PageSize    uint32 LE
//   [16:24] Reserved    8 bytes
//   [24:28] HeaderCRC   uint32 LE (CRC of bytes 0:24)
//   [28:32] Padding     4 bytes
//
// WAL record (variable-length, follows header):
//   [0]     RecordType  (1 byte)
//   [1:5]   Flags       uint32 LE (bit 0 = Snappy block, version 2)
//   [5:13]  LSN         (uint64 LE)
//   [13:21] TxID        (uint64 LE)
//   [21:25] PageID      (uint32 LE) — only for PAGE_IMAGE
//   [25:29] DataLen     uint32 LE — stored payload length
//   [29:33] RecordCRC   uint32 LE — CRC of header + stored payload
//   [33:33+DataLen]     Data (page image for PAGE_IMAGE, empty for BEGIN/COMMIT/ABORT)
//
// Record types: BEGIN (0x01), PAGE_IMAGE (0x02), COMMIT (0x03), ABORT (0x04),
//               CHECKPOINT (0x05).

const (
	WALMagic       = "TNSQWAL\x00"
	WALVersion     = uint32(2)
	WALFileHdrSize = 32
	WALRecHdrSize  = 33

	walVersionFullPages = uint32(1)
	walFlagSnappy       = uint32(1)
	walMinSnappySavings = 256
)

// WALRecordType identifies the kind of WAL record.
type WALRecordType uint8

const (
	WALRecordBegin      WALRecordType = 0x01
	WALRecordPageImage  WALRecordType = 0x02
	WALRecordCommit     WALRecordType = 0x03
	WALRecordAbort      WALRecordType = 0x04
	WALRecordCheckpoint WALRecordType = 0x05
)

func (rt WALRecordType) String() string {
	switch rt {
	case WALRecordBegin:
		return "BEGIN"
	case WALRecordPageImage:
		return "PAGE_IMAGE"
	case WALRecordCommit:
		return "COMMIT"
	case WALRecordAbort:
		return "ABORT"
	case WALRecordCheckpoint:
		return "CHECKPOINT"
	default:
		return fmt.Sprintf("UNKNOWN(0x%02x)", uint8(rt))
	}
}

// WALRecord is an in-memory representation of a WAL record.
type WALRecord struct {
	Type   WALRecordType
	LSN    LSN
	TxID   TxID
	PageID PageID
	Data   []byte // full page image for PAGE_IMAGE, nil otherwise
}

// ───────────────────────────────────────────────────────────────────────────
// WAL writer/reader
// ───────────────────────────────────────────────────────────────────────────

// WALFile manages the append-only WAL file.
type WALFile struct {
	mu             sync.Mutex
	f              *os.File
	path           string
	pageSize       int
	version        uint32
	nextLSN        LSN
	writePos       int64 // current write offset — avoids Seek syscall
	recordBuf      []byte
	compressedPage []byte
}

// OpenWALFile opens or creates a WAL file. If the file exists, it validates
// the header. If it does not exist, it writes a new header.
func OpenWALFile(path string, pageSize int) (*WALFile, error) {
	exists := true
	if _, err := os.Stat(path); os.IsNotExist(err) {
		exists = false
	}

	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0644)
	if err != nil {
		return nil, fmt.Errorf("open WAL: %w", err)
	}

	wf := &WALFile{f: f, path: path, pageSize: pageSize, version: WALVersion, nextLSN: 1}

	if exists {
		if err := wf.validateHeader(); err != nil {
			_ = f.Close()
			return nil, err
		}
	} else {
		if err := wf.writeHeader(); err != nil {
			_ = f.Close()
			return nil, err
		}
	}

	// Initialise writePos to the end of the file.
	endPos, err := f.Seek(0, io.SeekEnd)
	if err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("seek WAL end: %w", err)
	}
	wf.writePos = endPos

	return wf, nil
}

func (wf *WALFile) writeHeader() error {
	var hdr [WALFileHdrSize]byte
	copy(hdr[0:8], WALMagic)
	binary.LittleEndian.PutUint32(hdr[8:12], wf.version)
	binary.LittleEndian.PutUint32(hdr[12:16], uint32(wf.pageSize))
	// CRC of first 24 bytes
	c := crc32.Checksum(hdr[:24], crcTable)
	binary.LittleEndian.PutUint32(hdr[24:28], c)
	if _, err := wf.f.WriteAt(hdr[:], 0); err != nil {
		return fmt.Errorf("write WAL header: %w", err)
	}
	return wf.f.Sync()
}

func (wf *WALFile) validateHeader() error {
	header, err := readWALHeader(io.NewSectionReader(wf.f, 0, WALFileHdrSize))
	if err != nil {
		return err
	}
	if header.pageSize != wf.pageSize {
		return fmt.Errorf("WAL page size %d != expected %d", header.pageSize, wf.pageSize)
	}
	wf.version = header.version
	return nil
}

type walFileHeader struct {
	version  uint32
	pageSize int
}

func readWALHeader(r io.Reader) (walFileHeader, error) {
	var hdr [WALFileHdrSize]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return walFileHeader{}, fmt.Errorf("read WAL header: %w", err)
	}
	if string(hdr[0:8]) != WALMagic {
		return walFileHeader{}, fmt.Errorf("bad WAL magic")
	}
	ver := binary.LittleEndian.Uint32(hdr[8:12])
	if ver != walVersionFullPages && ver != WALVersion {
		return walFileHeader{}, fmt.Errorf("unsupported WAL version %d", ver)
	}
	ps := binary.LittleEndian.Uint32(hdr[12:16])
	if ps < MinPageSize || ps > MaxPageSize || ps&(ps-1) != 0 {
		return walFileHeader{}, fmt.Errorf("invalid WAL page size %d", ps)
	}
	stored := binary.LittleEndian.Uint32(hdr[24:28])
	computed := crc32.Checksum(hdr[:24], crcTable)
	if stored != computed {
		return walFileHeader{}, fmt.Errorf("WAL header CRC mismatch")
	}
	return walFileHeader{version: ver, pageSize: int(ps)}, nil
}

// AppendRecord writes a WAL record and assigns it a monotonic LSN.
// Returns the assigned LSN.
func (wf *WALFile) AppendRecord(rec *WALRecord) (LSN, error) {
	wf.mu.Lock()
	defer wf.mu.Unlock()

	if len(rec.Data) > wf.pageSize || (rec.Type == WALRecordPageImage && len(rec.Data) != wf.pageSize) {
		return 0, fmt.Errorf("invalid WAL %s payload size %d for page size %d", rec.Type, len(rec.Data), wf.pageSize)
	}
	lsn := wf.nextLSN
	wf.nextLSN++
	rec.LSN = lsn

	payload := rec.Data
	var flags uint32
	if wf.version == WALVersion && rec.Type == WALRecordPageImage {
		if wf.compressedPage == nil {
			wf.compressedPage = make([]byte, snappy.MaxEncodedLen(wf.pageSize))
		}
		encoded := snappy.Encode(wf.compressedPage, payload)
		if len(encoded) <= len(payload)-walMinSnappySavings {
			payload, flags = encoded, walFlagSnappy
		}
	}
	wf.recordBuf = marshalWALRecord(wf.recordBuf, rec, flags, payload)
	n, err := wf.f.WriteAt(wf.recordBuf, wf.writePos)
	if err != nil {
		return 0, fmt.Errorf("WAL append: %w", err)
	}
	wf.writePos += int64(n)
	return lsn, nil
}

// Sync fsyncs the WAL file to guarantee durability.
func (wf *WALFile) Sync() error {
	wf.mu.Lock()
	defer wf.mu.Unlock()
	return wf.f.Sync()
}

// Close closes the WAL file.
func (wf *WALFile) Close() error {
	wf.mu.Lock()
	defer wf.mu.Unlock()
	return wf.f.Close()
}

// Truncate resets the WAL file to just the header (after a checkpoint).
func (wf *WALFile) Truncate() error {
	wf.mu.Lock()
	defer wf.mu.Unlock()
	return wf.truncateLocked()
}

func (wf *WALFile) truncateLocked() error {
	if err := wf.f.Truncate(WALFileHdrSize); err != nil {
		return err
	}
	wf.writePos = WALFileHdrSize
	return wf.f.Sync()
}

// NextLSN returns the next LSN that will be assigned.
func (wf *WALFile) NextLSN() LSN {
	wf.mu.Lock()
	defer wf.mu.Unlock()
	return wf.nextLSN
}

// SetNextLSN allows recovery to set the LSN counter.
func (wf *WALFile) SetNextLSN(lsn LSN) {
	wf.mu.Lock()
	defer wf.mu.Unlock()
	wf.nextLSN = lsn
}

// ───────────────────────────────────────────────────────────────────────────
// Serialization
// ───────────────────────────────────────────────────────────────────────────

func marshalWALRecord(buf []byte, rec *WALRecord, flags uint32, payload []byte) []byte {
	dataLen := len(payload)
	size := WALRecHdrSize + dataLen
	if cap(buf) < size {
		buf = make([]byte, size)
	} else {
		buf = buf[:size]
	}
	clear(buf[:WALRecHdrSize])
	buf[0] = byte(rec.Type)
	binary.LittleEndian.PutUint32(buf[1:5], flags)
	binary.LittleEndian.PutUint64(buf[5:13], uint64(rec.LSN))
	binary.LittleEndian.PutUint64(buf[13:21], uint64(rec.TxID))
	binary.LittleEndian.PutUint32(buf[21:25], uint32(rec.PageID))
	binary.LittleEndian.PutUint32(buf[25:29], uint32(dataLen))
	// CRC placeholder at [29:33]
	if dataLen > 0 {
		copy(buf[WALRecHdrSize:], payload)
	}
	// Compute CRC over entire record with CRC field zeroed.
	binary.LittleEndian.PutUint32(buf[29:33], crc32.Checksum(buf, crcTable))
	return buf
}

func walFrameChecksum(frame []byte) uint32 {
	crc := crc32.Update(0, crcTable, frame[:29])
	crc = crc32.Update(crc, crcTable, zeroPageCRC[:])
	return crc32.Update(crc, crcTable, frame[WALRecHdrSize:])
}

type walFrameInfo struct {
	offset   int64
	size     uint32
	flags    uint32
	checksum uint32
}

// scanWALRecords visits the valid prefix after the file header. A partial
// or corrupt tail ends the scan. The visitor borrows the decoded payload
// until it returns.
func scanWALRecords(r io.Reader, frame []byte, version uint32, visit func(WALRecord, walFrameInfo) error) error {
	pageSize := uint32(len(frame) - WALRecHdrSize)
	header := frame[:WALRecHdrSize]
	var page []byte
	for offset := int64(WALFileHdrSize); ; {
		if _, err := io.ReadFull(r, header); err != nil {
			if err == io.EOF || err == io.ErrUnexpectedEOF {
				return nil
			}
			return fmt.Errorf("read WAL record at byte %d: %w", offset, err)
		}
		kind := WALRecordType(header[0])
		size := binary.LittleEndian.Uint32(header[25:29])
		if size > pageSize || (version == walVersionFullPages && kind == WALRecordPageImage && size != pageSize) {
			return nil
		}
		frameSize := WALRecHdrSize + int(size)
		data := frame[WALRecHdrSize:frameSize]
		if _, err := io.ReadFull(r, data); err != nil {
			if err == io.EOF || err == io.ErrUnexpectedEOF {
				return nil
			}
			return fmt.Errorf("read WAL payload at byte %d: %w", offset, err)
		}
		checksum := binary.LittleEndian.Uint32(header[29:33])
		if walFrameChecksum(frame[:frameSize]) != checksum {
			return nil
		}
		var flags uint32
		if version == WALVersion {
			flags = binary.LittleEndian.Uint32(header[1:5])
			if flags != 0 && (flags != walFlagSnappy || kind != WALRecordPageImage) {
				return fmt.Errorf("unsupported WAL flags %#x at byte %d", flags, offset)
			}
			if kind == WALRecordPageImage && (flags == 0 && size != pageSize || flags == walFlagSnappy && size >= pageSize) {
				return fmt.Errorf("invalid WAL page payload size %d at byte %d", size, offset)
			}
			if flags == walFlagSnappy {
				if page == nil {
					page = make([]byte, int(pageSize))
				}
				var err error
				data, err = decodeSnappyWALPage(page, data)
				if err != nil {
					return fmt.Errorf("decode WAL page at byte %d: %w", offset, err)
				}
			}
		}
		record := WALRecord{
			Type:   kind,
			LSN:    LSN(binary.LittleEndian.Uint64(header[5:13])),
			TxID:   TxID(binary.LittleEndian.Uint64(header[13:21])),
			PageID: PageID(binary.LittleEndian.Uint32(header[21:25])),
		}
		if len(data) != 0 {
			record.Data = data
		}
		if err := visit(record, walFrameInfo{offset: offset, size: uint32(frameSize), flags: flags, checksum: checksum}); err != nil {
			return err
		}
		offset += int64(frameSize)
	}
}

func decodeSnappyWALPage(page, payload []byte) ([]byte, error) {
	size, err := snappy.DecodedLen(payload)
	if err != nil {
		return nil, err
	}
	if size != len(page) {
		return nil, fmt.Errorf("Snappy page size %d, want %d", size, len(page))
	}
	return snappy.Decode(page, payload)
}

func scanWALFile(path string, visit func(WALRecord, walFrameInfo) error) (int, error) {
	f, err := os.Open(path)
	if err != nil {
		return 0, err
	}
	defer func() { _ = f.Close() }()

	header, err := readWALHeader(f)
	if err != nil {
		return 0, err
	}
	frame := make([]byte, WALRecHdrSize+header.pageSize)
	err = scanWALRecords(bufio.NewReaderSize(f, 64<<10), frame, header.version, visit)
	return header.pageSize, err
}

// ReadAllRecords reads the valid WAL prefix into caller-owned records.
func ReadAllRecords(path string) ([]*WALRecord, error) {
	var records []*WALRecord
	_, err := scanWALFile(path, func(record WALRecord, _ walFrameInfo) error {
		record.Data = bytes.Clone(record.Data)
		records = append(records, &record)
		return nil
	})
	if err != nil {
		return nil, err
	}
	return records, nil
}
