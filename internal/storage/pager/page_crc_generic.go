//go:build !arm64 || !gc || purego

package pager

func verifyPageGroup([]byte, int) bool { return false }
