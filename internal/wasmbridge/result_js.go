//go:build js && wasm

// Package wasmbridge transfers query results from Go to JavaScript.
package wasmbridge

import (
	"math"
	"strconv"
	"syscall/js"
	"unicode/utf8"
)

// Keep temporary JSON buffers bounded independently of the total result size.
// A row that exceeds the byte budget uses ValueOf instead of a JSON copy.
const (
	resultBatchRows  = 1024
	resultBatchBytes = 256 * 1024
)

// QueryResult preserves the native-object query response. Larger primitive
// results cross the boundary in bounded JSON batches. Values whose JSON
// semantics differ use ValueOf without disabling batching for adjacent rows.
func QueryResult(columns []string, rows [][]any, errMsg string, count int, elapsedNs int64) any {
	end, hint := 0, 0
	if len(rows) > resultBatchRows || (len(rows) >= 32 && utf8.ValidString(errMsg) && validColumns(columns)) {
		end, hint = jsonBatchEnd(rows, 0)
	}
	if end != 0 && end == len(rows) {
		data := appendJSONResult(hint, columns, rows, errMsg, count, elapsedNs)
		return js.Global().Get("JSON").Call("parse", string(data))
	}
	var cols any
	if columns != nil {
		values := make([]any, len(columns))
		for i, column := range columns {
			values[i] = column
		}
		cols = values
	}
	result := map[string]any{"columns": cols, "rows": nil, "count": count, "elapsed_ms": elapsedNs}
	if errMsg != "" {
		result["error"] = errMsg
	}
	if len(rows) > resultBatchRows || end > 0 {
		// push.apply appends at most resultBatchRows arguments per call. concat
		// would repeatedly copy the entire prefix as the result grows.
		output := js.Global().Get("Array").New()
		push := output.Get("push")
		jsonObject := js.Global().Get("JSON")
		var data []byte
		for start := 0; start < len(rows); {
			if end > start {
				if cap(data) == 0 {
					data = make([]byte, 0, hint)
				}
				data = appendJSONRows(data[:0], rows[start:end])
				batch := jsonObject.Call("parse", string(data))
				push.Call("apply", output, batch)
				start = end
			} else {
				output.SetIndex(start, js.ValueOf(rows[start]))
				start++
			}
			end, hint = jsonBatchEnd(rows, start)
		}
		result["rows"] = output
	} else if rows != nil {
		values := make([]any, len(rows))
		for i, row := range rows {
			values[i] = row
		}
		result["rows"] = values
	}
	return result
}

func appendJSONResult(hint int, columns []string, rows [][]any, errMsg string, count int, elapsedNs int64) []byte {
	data := append(make([]byte, 0, hint+64), `{"columns":`...)
	if columns == nil {
		data = append(data, "null"...)
	} else {
		data = append(data, '[')
		for i, column := range columns {
			if i != 0 {
				data = append(data, ',')
			}
			data = appendJSONText(data, column)
		}
		data = append(data, ']')
	}
	data = append(data, `,"rows":`...)
	data = appendJSONRows(data, rows)
	data = append(data, `,"count":`...)
	data = strconv.AppendInt(data, int64(count), 10)
	data = append(data, `,"elapsed_ms":`...)
	data = strconv.AppendInt(data, elapsedNs, 10)
	if errMsg != "" {
		data = append(data, `,"error":`...)
		data = appendJSONText(data, errMsg)
	}
	return append(data, '}')
}

// appendJSONRows only receives batches checked by jsonBatchEnd.
func appendJSONRows(dst []byte, rows [][]any) []byte {
	dst = append(dst, '[')
	for i, row := range rows {
		if i != 0 {
			dst = append(dst, ',')
		}
		dst = append(dst, '[')
		for j, value := range row {
			if j != 0 {
				dst = append(dst, ',')
			}
			dst = appendJSONCell(dst, value)
		}
		dst = append(dst, ']')
	}
	return append(dst, ']')
}

func appendJSONCell(dst []byte, value any) []byte {
	switch v := value.(type) {
	case nil:
		return append(dst, "null"...)
	case bool:
		return strconv.AppendBool(dst, v)
	case string:
		return appendJSONText(dst, v)
	case int:
		return strconv.AppendInt(dst, int64(v), 10)
	case int8:
		return strconv.AppendInt(dst, int64(v), 10)
	case int16:
		return strconv.AppendInt(dst, int64(v), 10)
	case int32:
		return strconv.AppendInt(dst, int64(v), 10)
	case int64:
		return strconv.AppendInt(dst, v, 10)
	case uint:
		return strconv.AppendUint(dst, uint64(v), 10)
	case uint8:
		return strconv.AppendUint(dst, uint64(v), 10)
	case uint16:
		return strconv.AppendUint(dst, uint64(v), 10)
	case uint32:
		return strconv.AppendUint(dst, uint64(v), 10)
	case uint64:
		return strconv.AppendUint(dst, v, 10)
	case float64:
		return strconv.AppendFloat(dst, v, 'g', -1, 64)
	default:
		panic("unvalidated cell in a JSON result batch")
	}
}

// JSON.parse needs control bytes, quotes and backslashes escaped. The batch
// check already validated UTF-8; the strings never appear inside HTML.
func appendJSONText(dst []byte, s string) []byte {
	const hex = "0123456789abcdef"
	dst = append(dst, '"')
	start := 0
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case c == '"' || c == '\\':
			dst = append(dst, s[start:i]...)
			dst = append(dst, '\\', c)
		case c < ' ':
			dst = append(dst, s[start:i]...)
			dst = append(dst, '\\', 'u', '0', '0', hex[c>>4], hex[c&15])
		default:
			continue
		}
		start = i + 1
	}
	dst = append(dst, s[start:]...)
	return append(dst, '"')
}

func validColumns(columns []string) bool {
	for _, column := range columns {
		if !utf8.ValidString(column) {
			return false
		}
	}
	return true
}

// jsonBatchEnd bounds the worst-case encoded size, including JSON escaping.
// It returns start if the first row needs the direct conversion path.
func jsonBatchEnd(rows [][]any, start int) (end, hint int) {
	bytes := 2 // outer brackets
	end, hint = start, 2
	for ; end < len(rows) && end-start < resultBatchRows; end++ {
		row := rows[end]
		if row == nil {
			break
		}
		estimate := 3
		size := 3 // row brackets and separator
		for _, value := range row {
			// Reserve typical scalar space separately from the conservative limit.
			typical := 6
			cellBytes := 32 // numeric scalars, booleans, null and separator
			switch v := value.(type) {
			case nil, bool, int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64:
			case string:
				if !utf8.ValidString(v) {
					return end, hint
				}
				// Check before multiplying: a very large string cannot overflow
				// the estimate on wasm's 32-bit int.
				if len(v) > resultBatchBytes/6 {
					return end, hint
				}
				typical = len(v) + 3
				cellBytes = 6*len(v) + 3
			case float64:
				if math.IsNaN(v) || math.IsInf(v, 0) || (v == 0 && math.Signbit(v)) {
					return end, hint
				}
			default:
				// In particular float32 JSON formatting can round differently from
				// ValueOf's float64 conversion, so it must keep the direct path.
				return end, hint
			}
			estimate += typical
			size += cellBytes
			if size > resultBatchBytes-bytes {
				return end, hint
			}
		}
		hint += estimate
		bytes += size
	}
	return end, hint
}

// MakeRows allocates one cell backing store rather than one per row. Capping
// each row's capacity keeps append from overwriting its neighbor.
func MakeRows(rowCount, columnCount int) [][]any {
	rows := make([][]any, rowCount)
	cells := make([]any, rowCount*columnCount)
	for i := range rows {
		start, end := i*columnCount, (i+1)*columnCount
		rows[i] = cells[start:end:end]
	}
	return rows
}
