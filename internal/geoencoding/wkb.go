// Package geoencoding contains service- and storage-independent geospatial
// wire-format codecs shared by SQL functions and file importers.
package geoencoding

import (
	"encoding/binary"
	"fmt"
	"math"
	"strconv"
)

const (
	maxWKBBytes  = 64 << 20
	maxWKBDepth  = 32
	ewkbZFlag    = uint32(0x80000000)
	ewkbMFlag    = uint32(0x40000000)
	ewkbSRIDFlag = uint32(0x20000000)
)

// WKBResult contains a decoded GeoJSON-shaped geometry and every EWKB SRID
// encountered in its top-level or nested geometry headers. Plain OGC/ISO WKB
// has no embedded SRID and leaves SRIDs empty.
type WKBResult struct {
	Geometry map[string]any
	SRIDs    []uint32
}

// DecodeWKB decodes OGC WKB, EWKB flags, and ISO SQL/MM Z/M/ZM type offsets.
// Z is preserved and M is consumed but dropped because GeoJSON has no measure
// ordinate.
func DecodeWKB(data []byte) (WKBResult, error) {
	reader := wkbReader{data: data, tree: true}
	geometry, err := reader.parse()
	if err != nil {
		return WKBResult{}, err
	}
	return WKBResult{Geometry: geometry.object(), SRIDs: reader.srids}, nil
}

// WKBInfo describes a fully validated WKB geometry. HasSRID covers nested
// headers too. GeoJSON is present only when requested.
type WKBInfo struct {
	Type    string
	HasSRID bool
	GeoJSON []byte
}

// InspectWKB walks the same parser as DecodeWKB without allocating a tree of
// coordinate slices. Binary imports need only validation and the type. Text
// imports can emit GeoJSON directly during the same traversal.
func InspectWKB(data []byte, asGeoJSON bool) (WKBInfo, error) {
	reader := wkbReader{data: data}
	if asGeoJSON {
		reader.json = make([]byte, 0, min(len(data)+48, 64<<10))
	}
	geometry, err := reader.parse()
	if err != nil {
		return WKBInfo{}, err
	}
	return WKBInfo{Type: geometry.name, HasSRID: reader.hasSRID, GeoJSON: reader.json}, nil
}

type wkbReader struct {
	data    []byte
	pos     int
	order   binary.ByteOrder
	tree    bool
	hasSRID bool
	srids   []uint32
	json    []byte
}

type wkbGeometry struct {
	name   string
	values []any
}

func (g wkbGeometry) object() map[string]any {
	if g.name == "GeometryCollection" {
		return map[string]any{"type": g.name, "geometries": g.values}
	}
	return map[string]any{"type": g.name, "coordinates": g.values}
}

func (reader *wkbReader) parse() (wkbGeometry, error) {
	if len(reader.data) > maxWKBBytes {
		return wkbGeometry{}, fmt.Errorf("WKB input is %d bytes, exceeding the %d byte limit", len(reader.data), maxWKBBytes)
	}
	g, err := reader.readGeometry(0, true)
	if err != nil {
		return wkbGeometry{}, err
	}
	if reader.pos != len(reader.data) {
		return wkbGeometry{}, reader.errorf("%d trailing byte(s) after geometry", len(reader.data)-reader.pos)
	}
	return g, nil
}

func (reader *wkbReader) errorf(format string, args ...any) error {
	return fmt.Errorf("WKB: %s (at byte %d)", fmt.Sprintf(format, args...), reader.pos)
}

func (reader *wkbReader) readByte() (byte, error) {
	if reader.pos >= len(reader.data) {
		return 0, reader.errorf("unexpected end of input")
	}
	value := reader.data[reader.pos]
	reader.pos++
	return value, nil
}

func (reader *wkbReader) readUint32() (uint32, error) {
	if reader.pos+4 > len(reader.data) {
		return 0, reader.errorf("unexpected end of input")
	}
	value := reader.order.Uint32(reader.data[reader.pos:])
	reader.pos += 4
	return value, nil
}

func (reader *wkbReader) readFloat64() (float64, error) {
	if reader.pos+8 > len(reader.data) {
		return 0, reader.errorf("unexpected end of input")
	}
	value := math.Float64frombits(reader.order.Uint64(reader.data[reader.pos:]))
	reader.pos += 8
	if math.IsNaN(value) || math.IsInf(value, 0) {
		return 0, reader.errorf("non-finite coordinate")
	}
	return value, nil
}

func (reader *wkbReader) readGeometry(depth int, object bool) (wkbGeometry, error) {
	if depth > maxWKBDepth {
		return wkbGeometry{}, reader.errorf("GeometryCollection nested more than %d deep", maxWKBDepth)
	}
	marker, err := reader.readByte()
	if err != nil {
		return wkbGeometry{}, err
	}
	switch marker {
	case 0:
		reader.order = binary.BigEndian
	case 1:
		reader.order = binary.LittleEndian
	default:
		return wkbGeometry{}, reader.errorf("invalid byte order marker 0x%02x", marker)
	}
	rawType, err := reader.readUint32()
	if err != nil {
		return wkbGeometry{}, err
	}
	hasZ := rawType&ewkbZFlag != 0
	hasM := rawType&ewkbMFlag != 0
	baseCode := rawType &^ (ewkbZFlag | ewkbMFlag | ewkbSRIDFlag)
	switch {
	case baseCode >= 3000 && baseCode < 4000:
		hasZ, hasM, baseCode = true, true, baseCode-3000
	case baseCode >= 2000 && baseCode < 3000:
		hasM, baseCode = true, baseCode-2000
	case baseCode >= 1000 && baseCode < 2000:
		hasZ, baseCode = true, baseCode-1000
	}
	if rawType&ewkbSRIDFlag != 0 {
		srid, err := reader.readUint32()
		if err != nil {
			return wkbGeometry{}, err
		}
		reader.hasSRID = true
		if reader.tree {
			reader.srids = append(reader.srids, srid)
		}
	}
	names := [...]string{"", "Point", "LineString", "Polygon", "MultiPoint", "MultiLineString", "MultiPolygon", "GeometryCollection"}
	if baseCode == 0 || baseCode >= uint32(len(names)) {
		return wkbGeometry{}, reader.errorf("unsupported WKB geometry type code %d", baseCode)
	}
	g := wkbGeometry{name: names[baseCode]}
	if reader.json != nil && object {
		if baseCode == 7 {
			reader.json = append(reader.json, `{"geometries":`...)
		} else {
			reader.json = append(reader.json, `{"coordinates":`...)
		}
	}

	switch baseCode {
	case 1:
		g.values, err = reader.readPosition(hasZ, hasM)
	case 2:
		g.values, err = reader.readPositionList(hasZ, hasM)
	case 3:
		g.values, err = reader.readPositionListList(hasZ, hasM)
	default:
		// Multi-geometries contain only their members' coordinates. A
		// GeometryCollection contains complete geometry objects instead.
		childType := ""
		if baseCode != 7 {
			childType = names[baseCode-3]
		}
		g.values, err = reader.readCollection(g.name, childType, depth)
	}
	if err != nil {
		return wkbGeometry{}, err
	}
	if reader.json != nil && object {
		reader.json = append(reader.json, `,"type":"`...)
		reader.json = append(reader.json, g.name...)
		reader.json = append(reader.json, '"', '}')
	}
	return g, nil
}

func (reader *wkbReader) readCollection(name, childType string, depth int) ([]any, error) {
	count, err := reader.readGeometryCount()
	if err != nil {
		return nil, err
	}
	values := reader.startArray(count)
	for i := uint32(0); i < count; i++ {
		reader.separator(i)
		child, err := reader.readGeometry(depth+1, childType == "")
		if err != nil {
			return nil, err
		}
		if childType != "" && child.name != childType {
			return nil, reader.errorf("%s member must be a %s, got %s", name, childType, child.name)
		}
		if reader.tree {
			if childType == "" {
				values[i] = child.object()
			} else {
				values[i] = child.values
			}
		}
	}
	reader.endArray()
	return values, nil
}

func (reader *wkbReader) startArray(n uint32) []any {
	if reader.tree {
		return make([]any, n)
	}
	if reader.json != nil {
		reader.json = append(reader.json, '[')
	}
	return nil
}

func (reader *wkbReader) separator(i uint32) {
	if reader.json != nil && i != 0 {
		reader.json = append(reader.json, ',')
	}
}

func (reader *wkbReader) endArray() {
	if reader.json != nil {
		reader.json = append(reader.json, ']')
	}
}

func (reader *wkbReader) readGeometryCount() (uint32, error) {
	count, err := reader.readUint32()
	if err != nil {
		return 0, err
	}
	if uint64(count) > uint64(len(reader.data)-reader.pos)/5 {
		return 0, reader.errorf("geometry count %d exceeds remaining input", count)
	}
	return count, nil
}

func (reader *wkbReader) readPosition(hasZ, hasM bool) ([]any, error) {
	n := uint32(2)
	if hasZ {
		n++
	}
	position := reader.startArray(n)
	for i := uint32(0); i < n; i++ {
		v, err := reader.readFloat64()
		if err != nil {
			return nil, err
		}
		if reader.tree {
			position[i] = v
		} else if reader.json != nil {
			reader.separator(i)
			// readFloat64 already rejected non-finite ordinates.
			reader.json, _ = AppendGeoJSONFloat(reader.json, v)
		}
	}
	if hasM {
		if _, err := reader.readFloat64(); err != nil {
			return nil, err
		}
	}
	reader.endArray()
	return position, nil
}

func (reader *wkbReader) readPositionList(hasZ, hasM bool) ([]any, error) {
	count, err := reader.readUint32()
	if err != nil {
		return nil, err
	}
	bytesPerPosition := 16
	if hasZ {
		bytesPerPosition += 8
	}
	if hasM {
		bytesPerPosition += 8
	}
	if uint64(count) > uint64(len(reader.data)-reader.pos)/uint64(bytesPerPosition) {
		return nil, reader.errorf("position count %d exceeds remaining input", count)
	}
	positions := reader.startArray(count)
	for i := uint32(0); i < count; i++ {
		reader.separator(i)
		position, err := reader.readPosition(hasZ, hasM)
		if err != nil {
			return nil, err
		}
		if reader.tree {
			positions[i] = position
		}
	}
	reader.endArray()
	return positions, nil
}

func (reader *wkbReader) readPositionListList(hasZ, hasM bool) ([]any, error) {
	count, err := reader.readUint32()
	if err != nil {
		return nil, err
	}
	if uint64(count) > uint64(len(reader.data)-reader.pos)/4 {
		return nil, reader.errorf("ring count %d exceeds remaining input", count)
	}
	lists := reader.startArray(count)
	for i := uint32(0); i < count; i++ {
		reader.separator(i)
		positions, err := reader.readPositionList(hasZ, hasM)
		if err != nil {
			return nil, err
		}
		if reader.tree {
			lists[i] = positions
		}
	}
	reader.endArray()
	return lists, nil
}

// AppendGeoJSONFloat formats f with the shortest
// round-tripping digits, in plain notation except below 1e-6 and from 1e21,
// where it switches to exponent form with the exponent's leading zero removed.
func AppendGeoJSONFloat(dst []byte, f float64) ([]byte, bool) {
	if math.IsNaN(f) || math.IsInf(f, 0) {
		return dst, false
	}
	format := byte('f')
	if abs := math.Abs(f); abs != 0 && (abs < 1e-6 || abs >= 1e21) {
		format = 'e'
	}
	dst = strconv.AppendFloat(dst, f, format, -1, 64)
	if format == 'e' {
		// clean up e-09 to e-9
		if n := len(dst); n >= 4 && dst[n-4] == 'e' && dst[n-3] == '-' && dst[n-2] == '0' {
			dst[n-2] = dst[n-1]
			dst = dst[:n-1]
		}
	}
	return dst, true
}
