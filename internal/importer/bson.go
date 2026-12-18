package importer

import (
	"bufio"
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"time"

	"github.com/SimonWaldherr/tinySQL/internal/bson"
	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

// ImportBSON reads concatenated length-prefixed documents, as in a collection dump.
func ImportBSON(ctx context.Context, db *storage.DB, tenant, tableName string, src io.Reader, opts *ImportOptions) (*ImportResult, error) {
	if opts == nil {
		opts = &ImportOptions{}
	}
	applyDefaults(opts)
	limit := opts.MaxRecordBytes
	if limit <= 0 {
		limit = 16 << 20
	}
	r := bufio.NewReader(limitInput(ctx, src, opts))
	var header [4]byte
	var buf []byte
	index := 0
	next := func(rec map[string]any) (map[string]any, error) {
		index++
		if _, err := io.ReadFull(r, header[:]); err != nil {
			if err == io.EOF {
				return nil, io.EOF
			}
			return nil, fmt.Errorf("BSON document %d header: %w", index, err)
		}
		n := int(int32(binary.LittleEndian.Uint32(header[:])))
		if n < 5 || n > limit {
			return nil, fmt.Errorf("BSON document %d: invalid size %d (limit %d)", index, n, limit)
		}
		if cap(buf) < n {
			buf = make([]byte, n)
		}
		buf = buf[:n]
		copy(buf, header[:])
		if _, err := io.ReadFull(r, buf[4:]); err != nil {
			if err == io.EOF {
				err = io.ErrUnexpectedEOF
			}
			return nil, fmt.Errorf("BSON document %d: %w", index, err)
		}
		if rec == nil {
			rec = make(map[string]any)
		}
		if err := bson.Decode(buf, rec); err != nil {
			return nil, fmt.Errorf("decode BSON document %d: %w", index, err)
		}
		return rec, nil
	}
	return importDocuments(ctx, db, tenant, tableName, opts, &ImportResult{Encoding: "bson", Errors: []string{}}, next, "BSON")
}

// Use the wire types directly. In particular, "001", "null" and empty
// strings in BSON are text, even when every sample looks like a literal.
func bsonValueType(v any) storage.ColType {
	switch x := v.(type) {
	case bson.Value:
		switch x.Type {
		case 5:
			return storage.BlobType
		case 7, 13, 14, 19:
			return storage.TextType
		}
		return storage.JsonType
	case int, int64:
		return storage.IntType
	case float64:
		return storage.Float64Type
	case bool:
		return storage.BoolType
	case time.Time:
		return storage.TimeType
	case []byte:
		return storage.BlobType
	case string:
		return storage.TextType
	default:
		return storage.JsonType
	}
}

func bsonColumnTypes(records []map[string]any, cols []string) []storage.ColType {
	types := make([]storage.ColType, len(cols))
	for i, col := range cols {
		types[i] = storage.TextType
		seen := false
		for _, rec := range records {
			v := rec[col]
			if v == nil {
				continue
			}
			kind := bsonValueType(v)
			if seen && types[i] != kind {
				types[i] = storage.JsonType
				break
			}
			types[i] = kind
			seen = true
		}
	}
	return types
}

func bsonCell(v any, kind storage.ColType) (any, error) {
	// Keep each variant of a mixed column as its own native value.
	if kind == storage.JsonType {
		return v, nil
	}
	if bsonValueType(v) != kind {
		return nil, fmt.Errorf("unexpected BSON value %T for %v", v, kind)
	}
	return v, nil
}
