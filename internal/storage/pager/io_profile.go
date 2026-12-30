package pager

import (
	"fmt"
	"strings"
)

// IOProfile selects per-open I/O tuning. It never changes the file format,
// page size, transaction boundaries or sync policy.
type IOProfile string

const (
	// IOProfileAuto is the zero value. IOProfileDefault explicitly selects
	// the fixed limits used when the storage medium cannot be identified.
	IOProfileAuto    IOProfile = ""
	IOProfileDefault IOProfile = "default"
	IOProfileHDD     IOProfile = "hdd"
	IOProfileSSD     IOProfile = "ssd"
	IOProfileNVMe    IOProfile = "nvme"
	IOProfileNetwork IOProfile = "network"
)

// ParseIOProfile accepts a storage hint from a connection string or Go config.
func ParseIOProfile(name string) (IOProfile, error) {
	switch profile := IOProfile(strings.ToLower(strings.TrimSpace(name))); profile {
	case IOProfileAuto, "auto":
		return IOProfileAuto, nil
	case IOProfileDefault, IOProfileHDD, IOProfileSSD, IOProfileNVMe, IOProfileNetwork:
		return profile, nil
	default:
		return "", fmt.Errorf("invalid io_profile %q (expected auto, default, hdd, ssd, nvme or network)", name)
	}
}

// Use page counts after opening the file. The stored page size can differ
// from the one requested by the caller.
type ioLimits struct {
	adaptive   bool
	startPages int
	scanPages  int
	tailPages  int
	writePages int
}

func profileLimits(profile IOProfile, pageSize, cachePages int) ioLimits {
	var start, limit int
	switch profile {
	case IOProfileHDD:
		start, limit = 128<<10, 1<<20
	case IOProfileSSD:
		start, limit = 64<<10, 256<<10
	case IOProfileNVMe:
		start, limit = 128<<10, 512<<10
	case IOProfileNetwork:
		start, limit = 256<<10, 1<<20
	default:
		// Preserve the fixed scan and overflow windows for existing callers.
		pages := auditReadAheadBytes / pageSize
		return ioLimits{startPages: pages, scanPages: pages, tailPages: overflowReadBatchPages, writePages: (256 << 10) / pageSize}
	}
	// A scan can have both a live leaf window and an overflow window.
	// Limit each to half the page cache, even on a high-latency device.
	pages := max(1, min(cachePages/2, limit/pageSize))
	return ioLimits{adaptive: true, startPages: min(pages, max(2, start/pageSize)), scanPages: pages, tailPages: pages, writePages: pages}
}

func (p *Pager) writeRunBytes() int {
	return max(1, p.limits.writePages) * p.pageSize
}
