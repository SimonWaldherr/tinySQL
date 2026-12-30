//go:build !darwin && !linux

package benchmarks

func benchmarkCPUTime() int64 { return 0 }
