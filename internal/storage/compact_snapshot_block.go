package storage

import (
	"fmt"
	"math/bits"
	"slices"
)

const (
	compactGobMaxBlockRows  = 8192
	compactGobMaxBlockCells = 1 << 20
)

const (
	compactGobNull uint8 = iota
	compactGobInt
	compactGobInt64
	compactGobFloat64
	compactGobText
	compactGobBool
	compactGobBytes
	compactGobVector
)

// A block uses concrete GOB slices for homogeneous columns. GOB then encodes
// the element type once rather than repeating an interface type for each cell.
// Rows is the fallback for unusual or heterogeneous values and ragged rows.
type compactGobBlock struct {
	RowCount int
	Rows     [][]any
	Columns  []compactGobColumn
}

type compactGobColumn struct {
	Kind    uint8
	Nulls   []byte
	Ints    []int
	Int64s  []int64
	Floats  []float64
	Text    []string
	Bools   []bool
	Bytes   [][]byte
	Vectors [][]float64
}

// resetForDecode clears fields a GOB record can omit. Keep the previous
// column buffers for the next block, but leave the decoded raw rows and the
// underlying BLOB and vector values owned by their current rows.
func (b *compactGobBlock) resetForDecode() {
	b.RowCount = 0
	b.Rows = nil
	for i := range b.Columns {
		column := &b.Columns[i]
		next := compactGobColumn{Nulls: column.Nulls[:0]}
		switch column.Kind {
		case compactGobInt:
			next.Ints = column.Ints[:0]
		case compactGobInt64:
			next.Int64s = column.Int64s[:0]
		case compactGobFloat64:
			next.Floats = column.Floats[:0]
		case compactGobText:
			clear(column.Text)
			next.Text = column.Text[:0]
		case compactGobBool:
			next.Bools = column.Bools[:0]
		case compactGobBytes:
			clear(column.Bytes)
			next.Bytes = column.Bytes[:0]
		case compactGobVector:
			clear(column.Vectors)
			next.Vectors = column.Vectors[:0]
		}
		*column = next
	}
	b.Columns = b.Columns[:0]
}

type compactGobShape struct {
	kind  uint8
	count int
}

type compactGobPacker struct {
	shapes  []compactGobShape
	columns []compactGobColumn
}

// pack returns a block for synchronous encoding. Its columns are valid until
// the next call. The same scratch backs the packed blocks of one table.
func (p *compactGobPacker) pack(rows [][]any, width int) compactGobBlock {
	for i := range p.columns {
		// Drop the previous block's borrowed cell references, including
		// ones past the next slice length if that block has more NULLs.
		c := &p.columns[i]
		clear(c.Text)
		clear(c.Bytes)
		clear(c.Vectors)
	}
	n := len(rows)
	raw := compactGobBlock{RowCount: n, Rows: rows}
	if n == 0 || n > compactGobMaxBlockRows || width <= 0 || width > compactGobMaxBlockCells/n {
		return raw
	}

	// Use the actual Go types, since a declared SQL type is insufficient to
	// distinguish registered custom values, literal widths, and coercions.
	if len(p.shapes) != width {
		p.shapes = make([]compactGobShape, width)
		p.columns = make([]compactGobColumn, width)
	} else {
		clear(p.shapes)
	}
	for _, row := range rows {
		if len(row) != width {
			return raw
		}
		for i, value := range row {
			if value == nil {
				continue
			}
			kind := compactGobKind(value)
			shape := &p.shapes[i]
			if kind == compactGobNull || (shape.kind != compactGobNull && kind != shape.kind) {
				return raw
			}
			shape.kind = kind
			shape.count++
		}
	}

	for i, shape := range p.shapes {
		c := &p.columns[i]
		if c.Kind != shape.kind {
			*c = compactGobColumn{Kind: shape.kind}
		}
		switch shape.kind {
		case compactGobInt:
			c.Ints, c.Nulls = compactGobValues(rows, i, shape.count, c.Ints, c.Nulls)
		case compactGobInt64:
			c.Int64s, c.Nulls = compactGobValues(rows, i, shape.count, c.Int64s, c.Nulls)
		case compactGobFloat64:
			c.Floats, c.Nulls = compactGobValues(rows, i, shape.count, c.Floats, c.Nulls)
		case compactGobText:
			c.Text, c.Nulls = compactGobValues(rows, i, shape.count, c.Text, c.Nulls)
		case compactGobBool:
			c.Bools, c.Nulls = compactGobValues(rows, i, shape.count, c.Bools, c.Nulls)
		case compactGobBytes:
			c.Bytes, c.Nulls = compactGobValues(rows, i, shape.count, c.Bytes, c.Nulls)
		case compactGobVector:
			c.Vectors, c.Nulls = compactGobValues(rows, i, shape.count, c.Vectors, c.Nulls)
		}
	}
	return compactGobBlock{RowCount: n, Columns: p.columns}
}

func compactGobKind(value any) uint8 {
	switch value.(type) {
	case int:
		return compactGobInt
	case int64:
		return compactGobInt64
	case float64:
		return compactGobFloat64
	case string:
		return compactGobText
	case bool:
		return compactGobBool
	case []byte:
		return compactGobBytes
	case []float64:
		return compactGobVector
	default:
		return compactGobNull
	}
}

func compactGobValues[T any](rows [][]any, column, count int, values []T, nulls []byte) ([]T, []byte) {
	values = slices.Grow(values[:0], count)
	nulls = nulls[:0]
	if count != len(rows) {
		bitmapBytes := (len(rows) + 7) / 8
		nulls = slices.Grow(nulls, bitmapBytes)[:bitmapBytes]
		clear(nulls)
	}
	for i, row := range rows {
		if value := row[column]; value != nil {
			values = append(values, value.(T))
		} else {
			nulls[i/8] |= 1 << (i % 8)
		}
	}
	return values, nulls
}

func (b compactGobBlock) validate(width int) error {
	n := b.RowCount
	if n < 1 || n > compactGobMaxBlockRows {
		return fmt.Errorf("invalid row count %d", n)
	}
	if b.Rows != nil {
		if len(b.Rows) != n || len(b.Columns) != 0 {
			return fmt.Errorf("invalid GOB fallback block")
		}
		return nil
	}
	if width <= 0 || width > compactGobMaxBlockCells/n || len(b.Columns) != width {
		return fmt.Errorf("invalid packed block width %d for table width %d", len(b.Columns), width)
	}
	for i, c := range b.Columns {
		if err := c.validate(n); err != nil {
			return fmt.Errorf("packed column %d: %w", i, err)
		}
	}
	return nil
}

// unpack reconstructs a validated block. If supplied, rows is the destination
// slice of the table's row directory.
func (b compactGobBlock) unpack(rows [][]any, width int) [][]any {
	if b.Rows != nil {
		if rows == nil {
			return b.Rows
		}
		copy(rows, b.Rows)
		return rows
	}
	if rows == nil {
		rows = make([][]any, b.RowCount)
	}
	for i := range rows {
		// Rows are independently owned so a surviving row cannot keep an
		// entire decoded block live after a DELETE.
		rows[i] = make([]any, width)
	}
	for i, c := range b.Columns {
		switch c.Kind {
		case compactGobInt:
			fillCompactGobColumn(rows, i, c.Nulls, c.Ints)
		case compactGobInt64:
			fillCompactGobColumn(rows, i, c.Nulls, c.Int64s)
		case compactGobFloat64:
			fillCompactGobColumn(rows, i, c.Nulls, c.Floats)
		case compactGobText:
			fillCompactGobText(rows, i, c.Nulls, c.Text)
		case compactGobBool:
			fillCompactGobColumn(rows, i, c.Nulls, c.Bools)
		case compactGobBytes:
			fillCompactGobColumn(rows, i, c.Nulls, c.Bytes)
		case compactGobVector:
			fillCompactGobColumn(rows, i, c.Nulls, c.Vectors)
		}
	}
	return rows
}

func (c compactGobColumn) validate(n int) error {
	counts := [...]int{
		compactGobInt:     len(c.Ints),
		compactGobInt64:   len(c.Int64s),
		compactGobFloat64: len(c.Floats),
		compactGobText:    len(c.Text),
		compactGobBool:    len(c.Bools),
		compactGobBytes:   len(c.Bytes),
		compactGobVector:  len(c.Vectors),
	}
	if int(c.Kind) >= len(counts) {
		return fmt.Errorf("unknown cell kind %d", c.Kind)
	}
	for kind, count := range counts {
		if kind != int(c.Kind) && count != 0 {
			return fmt.Errorf("unexpected values for cell kind %d", kind)
		}
	}
	if c.Kind == compactGobNull {
		if len(c.Nulls) != 0 {
			return fmt.Errorf("unexpected bitmap for all-NULL column")
		}
		return nil
	}

	present := n
	if len(c.Nulls) > 0 {
		if len(c.Nulls) != (n+7)/8 || c.Nulls[len(c.Nulls)-1]>>((n-1)%8+1) != 0 {
			return fmt.Errorf("invalid NULL bitmap")
		}
		for _, octet := range c.Nulls {
			present -= bits.OnesCount8(octet)
		}
	}
	if counts[c.Kind] != present {
		return fmt.Errorf("got %d values, want %d", counts[c.Kind], present)
	}
	return nil
}

func fillCompactGobColumn[T any](rows [][]any, column int, nulls []byte, values []T) {
	for i, row := range rows {
		if len(nulls) == 0 || nulls[i/8]&(1<<(i%8)) == 0 {
			row[column] = values[0]
			values = values[1:]
		}
	}
}

func fillCompactGobText(rows [][]any, column int, nulls []byte, values []string) {
	// Only build a dictionary when a short sample shows recurring labels.
	// Runs and high-cardinality columns use the original single-value path.
	if len(values) >= 256 && repeatedGobLabels(values[:32]) {
		fillGobLabels(rows, column, nulls, values)
		return
	}
	// Reuse the boxed string across runs of equal values. This also lets
	// duplicate string data from the decoder die when the block is reset.
	var last string
	var boxed any = ""
	for i, row := range rows {
		if len(nulls) == 0 || nulls[i/8]&(1<<(i%8)) == 0 {
			if value := values[0]; value != last {
				last, boxed = value, value
			}
			row[column] = boxed
			values = values[1:]
		}
	}
}

func repeatedGobLabels(sample []string) bool {
	var seen [8]string
	n := 0
	for _, s := range sample {
		if slices.Contains(seen[:n], s) {
			continue
		}
		if n == len(seen) {
			return false
		}
		seen[n] = s
		n++
	}
	return n > 1
}

func fillGobLabels(rows [][]any, column int, nulls []byte, values []string) {
	// Limit retention even if the remaining rows differ from the sample.
	labels := make(map[string]any, 16)
	for i, row := range rows {
		if len(nulls) != 0 && nulls[i/8]&(1<<(i%8)) != 0 {
			continue
		}
		v := values[0]
		values = values[1:]
		boxed, ok := labels[v]
		if !ok {
			boxed = v
			if len(labels) < 16 {
				labels[v] = boxed
			}
		}
		row[column] = boxed
	}
}
