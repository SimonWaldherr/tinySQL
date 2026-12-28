package engine

import (
	"os"
	"strconv"

	"github.com/SimonWaldherr/tinySQL/internal/resources"
)

// Scale the existing retrieval defaults proportionally below 4 GiB. The
// eight caches together have 992 MiB of defaults, leaving at least three
// quarters of a smaller soft limit for tables, active queries and the host.
func retrievalCacheLimit(variable string, fallback uint64) uint64 {
	return cacheByteLimit(variable, scaledCacheBytes(fallback, resources.MemoryLimit()))
}

func scaledCacheBytes(fallback uint64, limit int64) uint64 {
	const full = 4 << 30
	if limit >= full {
		return fallback
	}
	return fallback * uint64(limit) / full
}

func cacheByteLimit(variable string, fallback uint64) uint64 {
	if bytes, err := strconv.ParseUint(os.Getenv(variable), 10, 64); err == nil {
		return bytes
	}
	return fallback
}
