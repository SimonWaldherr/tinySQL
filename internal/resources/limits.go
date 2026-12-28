// Package resources shares process limits between storage and query workers.
package resources

import (
	"os"
	"runtime"
	"strconv"
)

var (
	workerLimit, _ = strconv.Atoi(os.Getenv("TINYSQL_MAX_WORKERS"))
	memoryLimit    = startupMemoryLimit()
)

// Workers bounds one parallel operation. Recheck GOMAXPROCS so a smaller
// runtime CPU quota takes effect without restarting the database.
func Workers() int {
	n := runtime.GOMAXPROCS(0)
	if workerLimit > 0 {
		return min(n, workerLimit)
	}
	return n
}

// MemoryLimit is the Go soft limit at process startup. A fixed snapshot
// keeps cache admission and eviction on the same budget.
func MemoryLimit() int64 { return memoryLimit }
