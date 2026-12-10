//go:build shapefile

package importer

import (
	"bufio"
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"math"
	"strings"
)

// readShapefileFeatures reads the mixed-endian SHP records and the fixed-width
// dBASE sidecar in parallel. SHP lengths are in 16-bit words.
func readShapefileFeatures(ctx context.Context, source, attributes io.Reader, zipped bool) ([]map[string]any, error) {
	source = bufio.NewReader(source)
	var header [100]byte
	if _, err := io.ReadFull(source, header[:]); err != nil {
		return nil, fmt.Errorf("read shapefile header: %w", err)
	}
	if binary.BigEndian.Uint32(header[:4]) != 9994 || binary.LittleEndian.Uint32(header[28:32]) != 1000 {
		return nil, fmt.Errorf("invalid shapefile header")
	}

	var fields []shapefileField
	var row []byte
	if attributes != nil {
		var err error
		fields, row, err = readShapefileDBFHeader(attributes, zipped)
		if err != nil {
			return nil, fmt.Errorf("read shapefile DBF header: %w", err)
		}
	}

	var features []map[string]any
	var record [8]byte
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if _, err := io.ReadFull(source, record[:]); err != nil {
			if err == io.EOF {
				return features, nil
			}
			return nil, fmt.Errorf("read shapefile record header: %w", err)
		}
		id := int32(binary.BigEndian.Uint32(record[:4]))
		words := int32(binary.BigEndian.Uint32(record[4:]))
		if words < 2 || id <= 0 {
			return nil, fmt.Errorf("invalid shapefile record number or length")
		}
		body := io.LimitedReader{R: source, N: int64(words) * 2}
		geometry, err := readShapefileGeometry(&body)
		if err == nil {
			_, err = io.Copy(io.Discard, &body) // Skip unused Z and M data.
			if err == nil && body.N != 0 {
				err = io.ErrUnexpectedEOF
			}
		}
		if err != nil {
			return nil, fmt.Errorf("read shapefile record %d: %w", id, err)
		}

		props := make(map[string]any, len(fields)+1)
		if zipped {
			props["shape_id"] = float64(id - 1) // Match numbers decoded from GeoJSON.
		}
		if attributes != nil {
			if _, err := io.ReadFull(attributes, row); err != nil {
				return nil, fmt.Errorf("read shapefile DBF record %d: %w", id, err)
			}
			if row[0] != ' ' && row[0] != '*' {
				return nil, fmt.Errorf("invalid shapefile DBF record marker for record %d", id)
			}
			for _, field := range fields {
				value := strings.Trim(string(row[field.start:field.end]), " ")
				if zipped {
					value = strings.TrimRight(value, "\x00 ")
				}
				props[field.name] = value
			}
		}
		features = append(features, map[string]any{"type": "Feature", "properties": props, "geometry": geometry})
	}
}

type shapefileField struct {
	name       string
	start, end int
}

func readShapefileDBFHeader(source io.Reader, zipped bool) ([]shapefileField, []byte, error) {
	var header [32]byte
	if _, err := io.ReadFull(source, header[:]); err != nil {
		return nil, nil, err
	}
	headerLen := int(binary.LittleEndian.Uint16(header[8:10]))
	rowLen := int(binary.LittleEndian.Uint16(header[10:12]))
	if headerLen < 33 || rowLen < 1 {
		return nil, nil, fmt.Errorf("invalid DBF header or record length")
	}
	// The fixed DBF header gives the offset of the first data record.
	descriptors := make([]byte, headerLen-len(header))
	if _, err := io.ReadFull(source, descriptors); err != nil {
		return nil, nil, err
	}
	var fields []shapefileField
	start := 1 // The first byte is the deletion marker.
	for len(descriptors) > 0 {
		if descriptors[0] == 0x0d {
			return fields, make([]byte, rowLen), nil
		}
		if len(descriptors) < 32 {
			break
		}
		name := strings.TrimRight(string(descriptors[:11]), "\x00")
		if zipped {
			name = strings.TrimSpace(name)
			if name == "" {
				name = fmt.Sprintf("field_%d", len(fields)+1)
			}
		}
		end := start + int(descriptors[16])
		if end > rowLen {
			return nil, nil, fmt.Errorf("DBF fields exceed record length")
		}
		fields = append(fields, shapefileField{name: name, start: start, end: end})
		start = end
		descriptors = descriptors[32:]
	}
	return nil, nil, fmt.Errorf("missing DBF field descriptor terminator")
}

func readShapefileGeometry(body *io.LimitedReader) (decodedGeometry, error) {
	var shapeType [4]byte
	var xy [16]byte
	if _, err := io.ReadFull(body, shapeType[:]); err != nil {
		return nil, err
	}
	kind := binary.LittleEndian.Uint32(shapeType[:])
	switch kind {
	case 0, 31: // Null Shape and MultiPatch have no GeoJSON geometry here.
		return nil, nil
	case 1, 11, 21: // Point, PointZ, PointM.
		if _, err := io.ReadFull(body, xy[:]); err != nil {
			return nil, err
		}
		return geoCoordinates[[2]float64]{Coordinates: decodeShapefilePoint(xy[:]), Type: "Point"}, nil
	case 3, 5, 8, 13, 15, 18, 23, 25, 28:
		// Multipart records share an XY bounding box and point count. Lines
		// and polygons also carry the offsets of the parts in the point array.
	default:
		return nil, fmt.Errorf("unsupported shapefile geometry type %d", kind)
	}

	multiPoint := kind == 8 || kind == 18 || kind == 28
	var counts [40]byte
	size := len(counts)
	if multiPoint {
		size -= 4
	}
	if _, err := io.ReadFull(body, counts[:size]); err != nil {
		return nil, err
	}
	var partCount uint32
	if !multiPoint {
		partCount = binary.LittleEndian.Uint32(counts[32:36])
	}
	pointCount := binary.LittleEndian.Uint32(counts[size-4 : size])
	if int64(partCount)*4+int64(pointCount)*16 > body.N {
		return nil, fmt.Errorf("shapefile part and point counts exceed record length")
	}

	parts := make([]int32, 0, min(int(partCount), 128))
	var offset [4]byte
	for range partCount {
		if _, err := io.ReadFull(body, offset[:]); err != nil {
			return nil, err
		}
		parts = append(parts, int32(binary.LittleEndian.Uint32(offset[:])))
	}
	// Grow with input consumed, since a truncated record can claim a large size.
	points := make([][2]float64, 0, min(int(pointCount), 256))
	for range pointCount {
		if _, err := io.ReadFull(body, xy[:]); err != nil {
			return nil, err
		}
		points = append(points, decodeShapefilePoint(xy[:]))
	}
	if multiPoint {
		return geoCoordinates[[][2]float64]{Coordinates: points, Type: "MultiPoint"}, nil
	}
	lines := shapefileParts(parts, points)
	if len(lines) == 0 {
		return nil, nil
	}
	if kind == 5 || kind == 15 || kind == 25 {
		if len(lines) == 1 {
			return geoCoordinates[[][][2]float64]{Coordinates: lines, Type: "Polygon"}, nil
		}
		polygons := make([][][][2]float64, len(lines))
		for i, line := range lines {
			polygons[i] = [][][2]float64{line}
		}
		return geoCoordinates[[][][][2]float64]{Coordinates: polygons, Type: "MultiPolygon"}, nil
	}
	if len(lines) == 1 {
		return geoCoordinates[[][2]float64]{Coordinates: lines[0], Type: "LineString"}, nil
	}
	return geoCoordinates[[][][2]float64]{Coordinates: lines, Type: "MultiLineString"}, nil
}

func decodeShapefilePoint(xy []byte) [2]float64 {
	return [2]float64{
		math.Float64frombits(binary.LittleEndian.Uint64(xy[:8])),
		math.Float64frombits(binary.LittleEndian.Uint64(xy[8:])),
	}
}

func shapefileParts(parts []int32, points [][2]float64) [][][2]float64 {
	if len(points) == 0 {
		return nil
	}
	if len(parts) == 0 {
		return [][][2]float64{points}
	}
	lines := make([][][2]float64, 0, len(parts))
	for i, raw := range parts {
		start, end := int(raw), len(points)
		if i+1 < len(parts) {
			end = int(parts[i+1])
		}
		if start >= 0 && start < len(points) && end >= start && end <= len(points) {
			lines = append(lines, points[start:end])
		}
	}
	return lines
}
