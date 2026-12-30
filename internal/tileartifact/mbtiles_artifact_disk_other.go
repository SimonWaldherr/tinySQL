//go:build !linux && !darwin && !freebsd && !openbsd && !netbsd && !js && !wasm && !baremetal

package tileartifact

func availableDiskBytes(string) int64 { return -1 }
