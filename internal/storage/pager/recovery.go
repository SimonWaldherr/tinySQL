package pager

import (
	"bufio"
	"cmp"
	"encoding/binary"
	"fmt"
	"io"
	"slices"
)

// Recovery validates the WAL before replay and retains offsets instead of
// page payloads. Each changed page is written from its newest committed image.
type recoveryImage struct {
	offset   int64
	lsn      LSN
	id       PageID
	size     uint32
	checksum uint32
}

type recoverTxEntry struct {
	images    []recoveryImage
	maxPage   PageID
	committed bool
	aborted   bool
}

type walReplayPlan struct {
	images  []recoveryImage
	maxLSN  LSN
	maxTxID TxID
	maxPage PageID
}

func planWALReplay(r io.Reader, frame []byte, version uint32, checkpoint LSN) (walReplayPlan, error) {
	plan := walReplayPlan{maxLSN: checkpoint}
	txs := make(map[TxID]*recoverTxEntry)
	err := scanWALRecords(r, frame, version, func(rec WALRecord, info walFrameInfo) error {
		plan.maxLSN = max(plan.maxLSN, rec.LSN)
		plan.maxTxID = max(plan.maxTxID, rec.TxID)
		switch rec.Type {
		case WALRecordBegin:
			txs[rec.TxID] = &recoverTxEntry{}
		case WALRecordPageImage:
			tx := txs[rec.TxID]
			if tx == nil {
				tx = &recoverTxEntry{}
				txs[rec.TxID] = tx
			}
			tx.maxPage = max(tx.maxPage, rec.PageID)
			if rec.LSN > checkpoint {
				tx.images = append(tx.images, recoveryImage{
					offset: info.offset, lsn: rec.LSN, id: rec.PageID, size: info.size, checksum: info.checksum,
				})
			}
		case WALRecordCommit:
			if tx := txs[rec.TxID]; tx != nil {
				tx.committed = true
			}
		case WALRecordAbort:
			if tx := txs[rec.TxID]; tx != nil {
				tx.aborted = true
			}
		}
		return nil
	})
	if err != nil {
		return walReplayPlan{}, err
	}

	latest := make(map[PageID]recoveryImage)
	for _, tx := range txs {
		if !tx.committed {
			continue
		}
		plan.maxPage = max(plan.maxPage, tx.maxPage)
		if tx.aborted {
			continue
		}
		for _, image := range tx.images {
			if prior, exists := latest[image.id]; !exists || image.lsn > prior.lsn {
				latest[image.id] = image
			}
		}
	}
	plan.images = make([]recoveryImage, 0, len(latest))
	for _, image := range latest {
		plan.images = append(plan.images, image)
	}
	slices.SortFunc(plan.images, func(a, b recoveryImage) int {
		return cmp.Compare(a.offset, b.offset)
	})
	return plan, nil
}

func (p *Pager) replayWAL(r io.ReaderAt, images []recoveryImage, frame []byte) error {
	const maxReadBytes = 128 << 10
	var page []byte
	for len(images) != 0 {
		start := images[0].offset
		count, size := 1, int(images[0].size)
		for count < len(images) && images[count].offset == start+int64(size) && size+int(images[count].size) <= maxReadBytes {
			size += int(images[count].size)
			count++
		}
		if cap(frame) < size {
			frame = make([]byte, maxReadBytes)
		}
		frames := frame[:size]
		if _, err := r.ReadAt(frames, start); err != nil {
			return fmt.Errorf("reread WAL images at byte %d: %w", start, err)
		}
		for _, image := range images[:count] {
			record := frames[:image.size]
			frames = frames[image.size:]
			// Only compressed page images are shorter than a full frame.
			var flags uint32
			if int(image.size) < WALRecHdrSize+p.pageSize {
				flags = walFlagSnappy
			}
			if WALRecordType(record[0]) != WALRecordPageImage ||
				(p.wal.version == WALVersion && binary.LittleEndian.Uint32(record[1:5]) != flags) ||
				LSN(binary.LittleEndian.Uint64(record[5:13])) != image.lsn ||
				PageID(binary.LittleEndian.Uint32(record[21:25])) != image.id ||
				binary.LittleEndian.Uint32(record[25:29]) != image.size-WALRecHdrSize ||
				binary.LittleEndian.Uint32(record[29:33]) != image.checksum ||
				walFrameChecksum(record) != image.checksum {
				return fmt.Errorf("WAL page image changed at byte %d", image.offset)
			}
			data := record[WALRecHdrSize:]
			if flags == walFlagSnappy {
				if page == nil {
					page = make([]byte, p.pageSize)
				}
				var err error
				data, err = decodeSnappyWALPage(page, data)
				if err != nil {
					return fmt.Errorf("decode WAL page at byte %d: %w", image.offset, err)
				}
			}
			if err := p.writePageRaw(image.id, data); err != nil {
				return fmt.Errorf("recover apply page %d: %w", image.id, err)
			}
		}
		images = images[count:]
	}
	return nil
}

func (p *Pager) recoverFlushSuperblock(plan walReplayPlan) error {
	if err := p.file.Sync(); err != nil {
		return err
	}
	// Advance both allocators beyond IDs observed in the WAL.
	p.sb.CheckpointLSN = plan.maxLSN
	p.sb.NextTxID = max(p.sb.NextTxID, plan.maxTxID+1)
	if next := plan.maxPage + 1; next > p.sb.NextPageID {
		p.sb.NextPageID = next
		p.sb.PageCount = uint64(next)
	}
	if err := p.writePageRaw(0, MarshalSuperblock(p.sb, p.pageSize)); err != nil {
		return fmt.Errorf("recover superblock: %w", err)
	}
	return p.file.Sync()
}

// Recover replays committed transactions before the pager accepts reads or
// writes. The WAL lock keeps the scan and replay on one stable file handle.
func (p *Pager) Recover() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	wal := p.wal
	if wal == nil {
		return fmt.Errorf("pager has no writable WAL")
	}
	wal.mu.Lock()
	defer wal.mu.Unlock()
	length := wal.writePos - WALFileHdrSize
	if length == 0 {
		// A clean checkpoint truncates the log and persists its final LSN.
		wal.nextLSN = LSN(p.sb.CheckpointLSN) + 1
		return nil
	}

	frame := make([]byte, WALRecHdrSize+p.pageSize)
	r := io.Reader(io.NewSectionReader(wal.f, WALFileHdrSize, length))
	if length >= 128<<10 {
		r = bufio.NewReaderSize(r, 128<<10)
	}
	plan, err := planWALReplay(r, frame, wal.version, LSN(p.sb.CheckpointLSN))
	if err != nil {
		return fmt.Errorf("recover read WAL: %w", err)
	}
	if len(plan.images) > 0 {
		if err := p.replayWAL(wal.f, plan.images, frame); err != nil {
			return err
		}
		if err := p.recoverFlushSuperblock(plan); err != nil {
			return err
		}
	}
	wal.nextLSN = plan.maxLSN + 1
	// Clear a torn tail even when the file contains no valid records, so
	// subsequent appends start at the beginning of a readable WAL.
	return wal.truncateLocked()
}
