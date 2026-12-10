package importer

import (
	"bufio"
	"context"
	"encoding/xml"
	"fmt"
	"io"
	"strconv"
	"strings"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

type kml struct {
	XMLName    xml.Name       `xml:"kml"`
	Document   *kmlDoc        `xml:"Document"`
	Placemarks []kmlPlacemark `xml:"Placemark"`
}

type kmlDoc struct {
	Placemarks []kmlPlacemark `xml:"Placemark"`
	Folders    []kmlFolder    `xml:"Folder"`
}

type kmlFolder struct {
	Placemarks []kmlPlacemark `xml:"Placemark"`
	Folders    []kmlFolder    `xml:"Folder"`
}

type kmlPlacemark struct {
	Name          string            `xml:"name"`
	Description   string            `xml:"description"`
	StyleURL      string            `xml:"styleUrl"`
	ExtendedData  *kmlExtendedData  `xml:"ExtendedData"`
	Point         *kmlPoint         `xml:"Point"`
	LineString    *kmlLineString    `xml:"LineString"`
	Polygon       *kmlPolygon       `xml:"Polygon"`
	MultiGeometry *kmlMultiGeometry `xml:"MultiGeometry"`
}

type kmlPoint struct {
	Coordinates string `xml:"coordinates"`
}
type kmlLineString struct {
	Coordinates string `xml:"coordinates"`
}
type kmlPolygon struct {
	OuterBoundary   kmlBoundary   `xml:"outerBoundaryIs"`
	InnerBoundaries []kmlBoundary `xml:"innerBoundaryIs"`
}
type kmlBoundary struct {
	LinearRing kmlLinearRing `xml:"LinearRing"`
}
type kmlLinearRing struct {
	Coordinates string `xml:"coordinates"`
}
type kmlMultiGeometry struct {
	Points          []kmlPoint         `xml:"Point"`
	LineStrings     []kmlLineString    `xml:"LineString"`
	Polygons        []kmlPolygon       `xml:"Polygon"`
	MultiGeometries []kmlMultiGeometry `xml:"MultiGeometry"`
}
type kmlExtendedData struct {
	Data       []kmlData       `xml:"Data"`
	SchemaData []kmlSchemaData `xml:"SchemaData"`
}
type kmlData struct {
	Name        string `xml:"name,attr"`
	DisplayName string `xml:"displayName"`
	Value       string `xml:"value"`
}
type kmlSchemaData struct {
	SchemaURL  string          `xml:"schemaUrl,attr"`
	SimpleData []kmlSimpleData `xml:"SimpleData"`
}
type kmlSimpleData struct {
	Name  string `xml:"name,attr"`
	Value string `xml:",chardata"`
}

// parseCoordinates parses KML coordinate text: lon,lat[,alt] pairs separated by spaces or newlines
func parseCoordinates(s string) [][]float64 {
	s = strings.TrimSpace(s)
	if s == "" {
		return nil
	}
	parts := strings.Fields(s)
	coords := make([][]float64, 0, len(parts))
	for _, p := range parts {
		x, rest, ok := strings.Cut(p, ",")
		if !ok {
			continue
		}
		y, tail, hasAltitude := strings.Cut(rest, ",")
		lon, errLon := strconv.ParseFloat(strings.TrimSpace(x), 64)
		lat, errLat := strconv.ParseFloat(strings.TrimSpace(y), 64)
		if errLon != nil || errLat != nil {
			continue
		}
		if hasAltitude {
			z, _, _ := strings.Cut(tail, ",")
			if altitude, err := strconv.ParseFloat(strings.TrimSpace(z), 64); err == nil {
				coords = append(coords, []float64{lon, lat, altitude})
				continue
			}
		}
		coords = append(coords, []float64{lon, lat})
	}
	return coords
}

// ImportKML imports KML Placemarks into a tinySQL table. Names/descriptions become properties.
func ImportKML(
	ctx context.Context,
	db *storage.DB,
	tenant string,
	tableName string,
	src io.Reader,
	opts *ImportOptions,
) (*ImportResult, error) {
	br := bufio.NewReader(src)
	dec := xml.NewDecoder(br)
	var root kml
	if err := dec.Decode(&root); err != nil {
		return nil, fmt.Errorf("decode kml: %w", err)
	}

	placemarks := collectKMLPlacemarks(root)
	if len(placemarks) == 0 {
		return nil, fmt.Errorf("no placemarks found in KML")
	}

	features := make([]map[string]any, 0, len(placemarks))
	for _, p := range placemarks {
		props := kmlProperties(p)
		geom := kmlPlacemarkGeometry(p)
		features = append(features, map[string]any{"type": "Feature", "properties": props, "geometry": geom})
	}

	return importDecodedGeoFeatures(ctx, db, tenant, tableName, features, opts)
}

func collectKMLPlacemarks(root kml) []kmlPlacemark {
	placemarks := append([]kmlPlacemark{}, root.Placemarks...)
	if root.Document != nil {
		placemarks = append(placemarks, root.Document.Placemarks...)
		for _, folder := range root.Document.Folders {
			placemarks = append(placemarks, collectKMLFolderPlacemarks(folder)...)
		}
	}
	return placemarks
}

func collectKMLFolderPlacemarks(folder kmlFolder) []kmlPlacemark {
	placemarks := append([]kmlPlacemark{}, folder.Placemarks...)
	for _, child := range folder.Folders {
		placemarks = append(placemarks, collectKMLFolderPlacemarks(child)...)
	}
	return placemarks
}

func kmlProperties(p kmlPlacemark) map[string]any {
	props := make(map[string]any)
	if p.Name != "" {
		props["name"] = p.Name
	}
	if p.Description != "" {
		props["description"] = p.Description
	}
	if p.StyleURL != "" {
		props["styleUrl"] = p.StyleURL
	}
	if p.ExtendedData != nil {
		for _, item := range p.ExtendedData.Data {
			if item.Name == "" {
				continue
			}
			props[item.Name] = item.Value
			if item.DisplayName != "" {
				props[item.Name+"_displayName"] = item.DisplayName
			}
		}
		for _, schema := range p.ExtendedData.SchemaData {
			if schema.SchemaURL != "" {
				props["schemaUrl"] = schema.SchemaURL
			}
			for _, item := range schema.SimpleData {
				if item.Name != "" {
					props[item.Name] = strings.TrimSpace(item.Value)
				}
			}
		}
	}
	return props
}

func kmlPlacemarkGeometry(p kmlPlacemark) decodedGeometry {
	if p.Point != nil {
		return kmlPointGeometry(*p.Point)
	}
	if p.LineString != nil {
		return kmlLineStringGeometry(*p.LineString)
	}
	if p.Polygon != nil {
		return kmlPolygonGeometry(*p.Polygon)
	}
	if p.MultiGeometry != nil {
		return kmlMultiGeometryValue(*p.MultiGeometry)
	}
	return nil
}

func kmlPointGeometry(point kmlPoint) decodedGeometry {
	coords := parseCoordinates(point.Coordinates)
	if len(coords) == 0 {
		return nil
	}
	return geoCoordinates[[]float64]{Coordinates: coords[0], Type: "Point"}
}

func kmlLineStringGeometry(line kmlLineString) decodedGeometry {
	coords := parseCoordinates(line.Coordinates)
	if len(coords) == 0 {
		return nil
	}
	return geoCoordinates[[][]float64]{Coordinates: coords, Type: "LineString"}
}

func kmlPolygonGeometry(poly kmlPolygon) decodedGeometry {
	outer := parseCoordinates(poly.OuterBoundary.LinearRing.Coordinates)
	if len(outer) == 0 {
		return nil
	}
	rings := make([][][]float64, 0, 1+len(poly.InnerBoundaries))
	rings = append(rings, outer)
	for _, inner := range poly.InnerBoundaries {
		hole := parseCoordinates(inner.LinearRing.Coordinates)
		if len(hole) > 0 {
			rings = append(rings, hole)
		}
	}
	return geoCoordinates[[][][]float64]{Coordinates: rings, Type: "Polygon"}
}

type kmlGeometryCollection struct {
	Geometries []decodedGeometry `json:"geometries"`
	Type       string            `json:"type"`
}

func (g kmlGeometryCollection) geometryType() string { return g.Type }

func kmlMultiGeometryValue(multi kmlMultiGeometry) decodedGeometry {
	geometries := make([]decodedGeometry, 0, len(multi.Points)+len(multi.LineStrings)+len(multi.Polygons)+len(multi.MultiGeometries))
	for _, point := range multi.Points {
		if geom := kmlPointGeometry(point); geom != nil {
			geometries = append(geometries, geom)
		}
	}
	for _, line := range multi.LineStrings {
		if geom := kmlLineStringGeometry(line); geom != nil {
			geometries = append(geometries, geom)
		}
	}
	for _, poly := range multi.Polygons {
		if geom := kmlPolygonGeometry(poly); geom != nil {
			geometries = append(geometries, geom)
		}
	}
	for _, child := range multi.MultiGeometries {
		if geom := kmlMultiGeometryValue(child); geom != nil {
			geometries = append(geometries, geom)
		}
	}
	if len(geometries) == 0 {
		return nil
	}
	return kmlGeometryCollection{Geometries: geometries, Type: "GeometryCollection"}
}
