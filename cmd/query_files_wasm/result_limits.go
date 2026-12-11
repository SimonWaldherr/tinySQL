//go:build js && wasm

package main

import (
	"fmt"

	tinysql "github.com/SimonWaldherr/tinySQL"
)

// resultLimitInfo describes a browser-facing materialized result. The engine
// may have produced more rows, but a capped result is never kept in the WASM
// pager or made available for export.
type resultLimitInfo struct {
	Truncated    bool
	Reason       string
	RowsProduced int
	RowsRetained int
	ResultBytes  int64
}

// limitResultForBrowser keeps the legacy multi-statement path from retaining
// an unbounded final result after execution. The stream path applies the same
// limits while rows are produced; a multi-statement script still materializes
// its final statement inside the engine and is labelled accordingly in the UI.
func limitResultForBrowser(result *tinysql.ResultSet) (*tinysql.ResultSet, resultLimitInfo, error) {
	if result == nil {
		return nil, resultLimitInfo{}, nil
	}

	info := resultLimitInfo{RowsProduced: len(result.Rows)}
	fields := newStreamFields(result.Cols)
	var scratch []byte
	for _, row := range result.Rows {
		if info.RowsRetained >= streamPreviewMaxRows {
			info.Truncated = true
			info.Reason = "row"
			break
		}
		var err error
		scratch, err = fields.appendRow(scratch[:0], row)
		if err != nil {
			return nil, resultLimitInfo{}, fmt.Errorf("measure row: %w", err)
		}
		rowBytes := int64(len(scratch))
		if info.ResultBytes+rowBytes > streamPreviewMaxBytes {
			info.Truncated = true
			info.Reason = "size"
			break
		}
		info.RowsRetained++
		info.ResultBytes += rowBytes
	}
	if !info.Truncated {
		return result, info, nil
	}
	// Detach the retained prefix so discarded rows can be collected.
	return &tinysql.ResultSet{
		Cols: append([]string(nil), result.Cols...),
		Rows: append([]tinysql.Row{}, result.Rows[:info.RowsRetained]...),
	}, info, nil
}

func applyResultLimitPayload(payload map[string]interface{}, info resultLimitInfo) {
	if !info.Truncated {
		return
	}
	payload["previewOnly"] = true
	payload["truncated"] = true
	payload["truncationReason"] = info.Reason
	payload["resultLimitRows"] = streamPreviewMaxRows
	payload["resultLimitBytes"] = streamPreviewMaxBytes
	payload["rowsScanned"] = info.RowsProduced
	payload["rowsProduced"] = info.RowsProduced
	payload["rowsRetained"] = info.RowsRetained
	payload["resultBytes"] = info.ResultBytes
	payload["materialized"] = true
}
