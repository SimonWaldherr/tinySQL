// Excel (.xlsx) export. Writes a minimal but valid Office Open XML
// SpreadsheetML workbook: one sheet, no shared-string table (every text
// value is written as an inline string, which the format supports natively
// and avoids the bookkeeping of a separate dictionary part), and the
// boilerplate parts (content types, relationships, a single default style)
// every reader — including Excel itself — expects to find. Built with only
// archive/zip and encoding/xml (both stdlib), matching this package's
// existing hand-rolled GeoJSON/TopoJSON/SQL writers: no third-party XLSX
// dependency.
package exporter

import (
	"archive/zip"
	"bytes"
	"io"
	"strconv"
	"strings"

	"github.com/SimonWaldherr/tinySQL/internal/engine"
)

const xlsxContentTypesXML = `<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types">
<Default Extension="rels" ContentType="application/vnd.openxmlformats-package.relationships+xml"/>
<Default Extension="xml" ContentType="application/xml"/>
<Override PartName="/xl/workbook.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet.main+xml"/>
<Override PartName="/xl/worksheets/sheet1.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.worksheet+xml"/>
<Override PartName="/xl/styles.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.styles+xml"/>
</Types>
`

const xlsxRootRelsXML = `<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">
<Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/officeDocument" Target="xl/workbook.xml"/>
</Relationships>
`

const xlsxWorkbookRelsXML = `<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">
<Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet" Target="worksheets/sheet1.xml"/>
<Relationship Id="rId2" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/styles" Target="styles.xml"/>
</Relationships>
`

const xlsxWorkbookXML = `<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<workbook xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main" xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships">
<sheets><sheet name="Sheet1" sheetId="1" r:id="rId1"/></sheets>
</workbook>
`

// xlsxStylesXML defines exactly one cell format (the default), which is all
// a reader-only-of-values export needs; Excel requires this part to exist
// at all, even trivially, or it opens the file with a repair prompt.
const xlsxStylesXML = `<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<styleSheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">
<fonts count="1"><font><sz val="11"/><name val="Calibri"/></font></fonts>
<fills count="1"><fill><patternFill patternType="none"/></fill></fills>
<borders count="1"><border><left/><right/><top/><bottom/><diagonal/></border></borders>
<cellStyleXfs count="1"><xf numFmtId="0" fontId="0" fillId="0" borderId="0"/></cellStyleXfs>
<cellXfs count="1"><xf numFmtId="0" fontId="0" fillId="0" borderId="0" xfId="0"/></cellXfs>
</styleSheet>
`

// ExportXLSX writes rs as a single-sheet Excel workbook to w. Numeric Go
// values (int*/uint*/float*) become native numeric cells and bool becomes a
// native boolean cell, so a SUM/AVERAGE formula over an exported numeric
// column works without a manual "convert to number" step in Excel; every
// other value (including time.Time, formatted like the other exporters'
// valueToString) is written as an inline string cell.
func ExportXLSX(w io.Writer, rs *engine.ResultSet, opts Options) error {
	zw := zip.NewWriter(w)

	if err := xlsxWriteRaw(zw, "[Content_Types].xml", xlsxContentTypesXML); err != nil {
		return err
	}
	if err := xlsxWriteRaw(zw, "_rels/.rels", xlsxRootRelsXML); err != nil {
		return err
	}
	if err := xlsxWriteRaw(zw, "xl/_rels/workbook.xml.rels", xlsxWorkbookRelsXML); err != nil {
		return err
	}
	if err := xlsxWriteRaw(zw, "xl/styles.xml", xlsxStylesXML); err != nil {
		return err
	}
	if err := xlsxWriteRaw(zw, "xl/workbook.xml", xlsxWorkbookXML); err != nil {
		return err
	}

	sheet, err := zw.Create("xl/worksheets/sheet1.xml")
	if err != nil {
		return err
	}
	if err := xlsxWriteSheet(sheet, rs, opts); err != nil {
		return err
	}

	return zw.Close()
}

func xlsxWriteRaw(zw *zip.Writer, name, content string) error {
	f, err := zw.Create(name)
	if err != nil {
		return err
	}
	_, err = io.WriteString(f, content)
	return err
}

func xlsxWriteSheet(w io.Writer, rs *engine.ResultSet, opts Options) error {
	if _, err := io.WriteString(w, `<?xml version="1.0" encoding="UTF-8" standalone="yes"?>`+"\n"+
		`<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main"><sheetData>`+"\n"); err != nil {
		return err
	}

	keys := resultColumnKeys(rs.Cols)
	columnRefs := make([]string, len(rs.Cols))
	for i := range columnRefs {
		columnRefs[i] = xlsxColumnRef(i)
	}

	var row bytes.Buffer
	fields := textFields{hex: strings.EqualFold(opts.BinaryEncoding, "hex")}
	var rowNumber [24]byte
	writeRow := func(n int, values engine.Row) error {
		row.Reset()
		number := strconv.AppendInt(rowNumber[:0], int64(n), 10)
		row.WriteString(`<row r="`)
		row.Write(number)
		row.WriteString(`">`)
		for i, key := range keys {
			if n == 1 {
				xlsxAppendCell(&row, columnRefs[i], number, rs.Cols[i], &fields)
			} else {
				xlsxAppendCell(&row, columnRefs[i], number, values[key], &fields)
			}
		}
		row.WriteString("</row>\n")
		_, err := w.Write(row.Bytes())
		return err
	}
	if err := writeRow(1, nil); err != nil {
		return err
	}
	for i, values := range rs.Rows {
		if err := writeRow(i+2, values); err != nil {
			return err
		}
	}

	_, err := io.WriteString(w, "</sheetData></worksheet>\n")
	return err
}

// xlsxAppendCell renders one cell, choosing a native numeric or boolean
// XLSX cell type when v's Go type allows it and an inline string otherwise.
func xlsxAppendCell(row *bytes.Buffer, column string, rowNumber []byte, v any, fields *textFields) {
	if v == nil {
		return
	}
	row.WriteString(`<c r="`)
	row.WriteString(column)
	row.Write(rowNumber)

	var scratch [32]byte
	var number []byte
	switch t := v.(type) {
	case bool:
		row.WriteString(`" t="b"><v>`)
		if t {
			row.WriteByte('1')
		} else {
			row.WriteByte('0')
		}
		row.WriteString(`</v></c>`)
		return
	case int:
		number = strconv.AppendInt(scratch[:0], int64(t), 10)
	case int8:
		number = strconv.AppendInt(scratch[:0], int64(t), 10)
	case int16:
		number = strconv.AppendInt(scratch[:0], int64(t), 10)
	case int32:
		number = strconv.AppendInt(scratch[:0], int64(t), 10)
	case int64:
		number = strconv.AppendInt(scratch[:0], t, 10)
	case uint:
		number = strconv.AppendUint(scratch[:0], uint64(t), 10)
	case uint8:
		number = strconv.AppendUint(scratch[:0], uint64(t), 10)
	case uint16:
		number = strconv.AppendUint(scratch[:0], uint64(t), 10)
	case uint32:
		number = strconv.AppendUint(scratch[:0], uint64(t), 10)
	case uint64:
		number = strconv.AppendUint(scratch[:0], t, 10)
	case float32:
		number = strconv.AppendFloat(scratch[:0], float64(t), 'g', -1, 32)
	case float64:
		number = strconv.AppendFloat(scratch[:0], t, 'g', -1, 64)
	default:
		row.WriteString(`" t="inlineStr"><is><t xml:space="preserve">`)
		_ = fields.write(row, v)
		row.WriteString(`</t></is></c>`)
		return
	}
	row.WriteString(`"><v>`)
	row.Write(number)
	row.WriteString(`</v></c>`)
}

// xlsxColumnRef renders a zero-based column as Excel's letter prefix.
func xlsxColumnRef(col int) string {
	var letters [16]byte
	i := len(letters)
	for n := col + 1; n > 0; n /= 26 {
		n--
		i--
		letters[i] = byte('A' + n%26)
	}
	return string(letters[i:])
}
