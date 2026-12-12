package storage

import (
	"bufio"
	"encoding/gob"
	"errors"
	"fmt"
	"io"
)

// 0xf7 would specify a nine-byte GOB length, which legacy decoders reject.
// The GOB records after it are a table count, one header and a bounded
// sequence of row blocks per table, the catalog, and optional WAL fields.
const compactSnapshotMagic = "\xf7TSQLGS1"

const compactSnapshotBlockBytes = 4 << 20

type compactSnapshotTable struct {
	Table  diskTable
	Rows   int
	Blocks int
}

func snapshotDecoder(r io.Reader) (*gob.Decoder, bool, error) {
	// GOB reads directly from a byte reader. Reuse an existing buffer or
	// in-memory reader and put the legacy length byte back after probing.
	br, ok := r.(interface {
		io.Reader
		io.ByteScanner
	})
	if !ok {
		br = bufio.NewReaderSize(r, serializationBufferSize)
	}
	first, err := br.ReadByte()
	if err == io.EOF {
		return gob.NewDecoder(br), false, nil
	}
	if err != nil {
		return nil, false, err
	}
	if first != compactSnapshotMagic[0] {
		if err := br.UnreadByte(); err != nil {
			return nil, false, err
		}
		return gob.NewDecoder(br), false, nil
	}
	var magic [len(compactSnapshotMagic)]byte
	magic[0] = first
	if _, err := io.ReadFull(br, magic[1:]); err != nil {
		if errors.Is(err, io.EOF) {
			err = io.ErrUnexpectedEOF
		}
		return nil, true, fmt.Errorf("read compact GOB snapshot header: %w", err)
	}
	if string(magic[:]) != compactSnapshotMagic {
		return nil, true, fmt.Errorf("unsupported GOB snapshot header %q", magic[:])
	}
	return gob.NewDecoder(br), true, nil
}

func writeCompactSnapshotTables(enc *gob.Encoder, dump []diskTable, borrowedRows bool) error {
	if err := enc.Encode(len(dump)); err != nil {
		return err
	}
	for i := range dump {
		table := dump[i]
		rows := table.Rows
		table.Rows = nil
		dump[i] = diskTable{}

		spans := splitRowBlocksBounded(rows, compactSnapshotBlockBytes, compactGobMaxBlockRows)
		header := compactSnapshotTable{Table: table, Rows: len(rows), Blocks: len(spans)}
		if err := enc.Encode(header); err != nil {
			return fmt.Errorf("encode table %q: %w", table.Name, err)
		}
		var packer compactGobPacker
		normalizeJSON := borrowedRows && hasDiskJSONColumns(table.Cols)
		for i, span := range spans {
			blockRows := rows[span.start:span.end]
			if normalizeJSON {
				blockRows = diskRowsFromTable(table.Cols, blockRows)
			}
			block := packer.pack(blockRows, len(table.Cols))
			if err := enc.Encode(block); err != nil {
				return fmt.Errorf("encode table %q block %d: %w", table.Name, i, err)
			}
			if !borrowedRows {
				clear(blockRows)
			}
		}
	}
	return nil
}

// skip reads structurally valid compact tables without reconstructing rows.
// Metadata readers use this to reach the trailing fields without restoring rows.
func readSnapshotTables(dec *gob.Decoder, compact, skip bool) ([]diskTable, error) {
	var dump []diskTable
	if !compact {
		err := dec.Decode(&dump)
		return dump, err
	}
	var tables int
	if err := dec.Decode(&tables); err != nil {
		return nil, fmt.Errorf("decode compact GOB table count: %w", err)
	}
	if tables < 0 {
		return nil, fmt.Errorf("invalid compact GOB table count %d", tables)
	}
	for i := 0; i < tables; i++ {
		var header compactSnapshotTable
		if err := dec.Decode(&header); err != nil {
			return nil, fmt.Errorf("decode compact GOB table %d: %w", i, err)
		}
		if header.Table.Rows != nil || header.Rows < 0 || header.Blocks < 0 ||
			header.Blocks > header.Rows || (header.Rows > 0) != (header.Blocks > 0) {
			return nil, fmt.Errorf("invalid compact GOB table header for %q", header.Table.Name)
		}
		table := header.Table
		remaining := header.Rows
		var rowBlocks [][][]any
		var block compactGobBlock
		for j := 0; j < header.Blocks; j++ {
			block.resetForDecode()
			if err := dec.Decode(&block); err != nil {
				return nil, fmt.Errorf("decode table %q block %d: %w", table.Name, j, err)
			}
			if block.RowCount <= 0 || block.RowCount > min(remaining, compactGobMaxBlockRows) {
				return nil, fmt.Errorf("invalid row count in table %q block %d", table.Name, j)
			}
			start := header.Rows - remaining
			remaining -= block.RowCount
			width := len(table.Cols)
			if err := block.validate(width); err != nil {
				return nil, fmt.Errorf("decode table %q block %d: %w", table.Name, j, err)
			}
			if skip {
				continue
			}
			end := start + block.RowCount
			// With at least half the rows validated, the final directory
			// costs at most twice the space justified by decoded data.
			if table.Rows == nil && remaining <= end {
				if start == 0 && remaining == 0 {
					table.Rows = block.unpack(nil, width)
					continue
				}
				table.Rows = make([][]any, header.Rows)
				pos := 0
				for _, rows := range rowBlocks {
					pos += copy(table.Rows[pos:], rows)
				}
				rowBlocks = nil
			}
			if table.Rows != nil {
				block.unpack(table.Rows[start:end], width)
			} else {
				rowBlocks = append(rowBlocks, block.unpack(nil, width))
			}
		}
		if remaining != 0 {
			return nil, fmt.Errorf("incomplete compact GOB table %q", table.Name)
		}
		if !skip {
			dump = append(dump, table)
		}
	}
	return dump, nil
}
