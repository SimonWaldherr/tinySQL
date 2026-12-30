//go:build !baremetal

package tileartifact

import (
	"os"
	"syscall"
)

func artifactChangeTime(info os.FileInfo) (artifactFileChangeTime, bool) {
	if stat, ok := info.Sys().(*syscall.Stat_t); ok && stat.Ctim.Sec != 0 {
		return artifactFileChangeTime{int64(stat.Ctim.Sec), int64(stat.Ctim.Nsec)}, true
	}
	return artifactFileChangeTime{}, false
}
