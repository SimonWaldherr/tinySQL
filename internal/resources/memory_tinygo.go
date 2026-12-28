//go:build tinygo || tinygo.wasm || baremetal

package resources

import "math"

func startupMemoryLimit() int64 { return math.MaxInt64 }
