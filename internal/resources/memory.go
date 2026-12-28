//go:build !tinygo && !tinygo.wasm && !baremetal

package resources

import "runtime/debug"

func startupMemoryLimit() int64 {
	// A negative argument reads the current value without modifying it.
	return debug.SetMemoryLimit(-1)
}
