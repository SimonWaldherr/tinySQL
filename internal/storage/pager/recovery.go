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

func planWALReplay(r io.Reader, frame []byte, checkpoint LSN) (walReplayPlan, error) {
	plan := walReplayPlan{maxLSN: checkpoint}
	txs := make(map[TxID]*recoverTxEntry)
	err := scanWALRecords(r, frame, func(rec WALRecord, offset int64, checksum uint32) {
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
				tx.images = append(tx.images, recoveryImage{offset: offset, lsn: rec.LSN, id: rec.PageID, checksum: checksum})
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
	recordSize := len(frame)
	const maxReadBytes = 128 << 10
	maxRecords := max(1, maxReadBytes/recordSize)
	for len(images) != 0 {
		segments := 1
		for segments < min(len(images), maxRecords) && images[segments].offset-images[segments-1].offset == int64(recordSize) {
			segments++
		}
		size := segments * recordSize
		if cap(frame) < size {
			frame = make([]byte, size)
		}
		frames := frame[:size]
		if _, err := r.ReadAt(frames, images[0].offset); err != nil {
			return fmt.Errorf("reread WAL images at byte %d: %w", images[0].offset, err)
		}
		for i, image := range images[:segments] {
			record := frames[i*recordSize : (i+1)*recordSize]
			if WALRecordType(record[0]) != WALRecordPageImage ||
				LSN(binary.LittleEndian.Uint64(record[5:13])) != image.lsn ||
				PageID(binary.LittleEndian.Uint32(record[21:25])) != image.id ||
				binary.LittleEndian.Uint32(record[29:33]) != image.checksum ||
				walFrameChecksum(record) != image.checksum {
				return fmt.Errorf("WAL page image changed at byte %d", image.offset)
			}
			if err := p.writePageRaw(image.id, record[WALRecHdrSize:]); err != nil {
				return fmt.Errorf("recover apply page %d: %w", image.id, err)
			}
		}
		images = images[segments:]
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
	plan, err := planWALReplay(r, frame, LSN(p.sb.CheckpointLSN))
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
