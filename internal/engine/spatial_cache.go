package engine

import "unsafe"

type geoGridBuild struct {
	done chan struct{}
	idx  *geoGridIndex
}

// The sorted columns share the postings with the cell map. Count each
// backing array once and allow for slack in the map's buckets.
func (idx *geoGridIndex) estimatedBytes(key geoIndexCacheKey) uint64 {
	bytes := uint64(unsafe.Sizeof(*idx)+unsafe.Sizeof(key)) + uint64(len(key.tenant)+len(key.table))
	bytes += uint64(cap(idx.centroids)) * uint64(unsafe.Sizeof(geoGridCentroid{}))
	bytes += uint64(cap(idx.bboxes)) * uint64(unsafe.Sizeof(geoEditBBox{}))
	bytes += uint64(cap(idx.valid)) + 4*(uint64(cap(idx.overflow))+uint64(cap(idx.centroidOutliers)))
	if idx.points != nil {
		return bytes + uint64(unsafe.Sizeof(*idx.points)) + 4*uint64(cap(idx.points.offsets)) + idx.postingBytes
	}
	bytes += uint64(cap(idx.columns)) * uint64(unsafe.Sizeof(geoGridColumn{}))
	const perCell = unsafe.Sizeof(geoGridColumnCell{}) + unsafe.Sizeof(geoCellID{}) + unsafe.Sizeof([]int32(nil)) + 16
	bytes += uint64(len(idx.cells)) * uint64(perCell)
	return bytes + idx.postingBytes
}

func deleteGeoGridLocked(key geoIndexCacheKey) {
	geoGridCacheBytes -= geoGridCache[key].cacheBytes
	delete(geoGridCache, key)
}

func putGeoGridLocked(key geoIndexCacheKey, idx *geoGridIndex) {
	if prior := geoGridCache[key]; prior != nil && (prior.table == idx.table || idx.cacheBytes <= geoGridCacheMaxBytes) {
		deleteGeoGridLocked(key)
	}
	if idx.cacheBytes > geoGridCacheMaxBytes {
		return
	}
	available := geoGridCacheMaxBytes - idx.cacheBytes
	for k := range geoGridCache {
		if len(geoGridCache) < geoGridCacheMaxEntries && geoGridCacheBytes <= available {
			break
		}
		deleteGeoGridLocked(k)
	}
	geoGridCache[key] = idx
	geoGridCacheBytes += idx.cacheBytes
}
