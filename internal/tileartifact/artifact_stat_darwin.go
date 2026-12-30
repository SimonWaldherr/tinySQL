//go:build !baremetal

package tileartifact

import (
	"os"
	"syscall"
)

func artifactChangeTime(info os.FileInfo) (artifactFileChangeTime, bool) {
	if stat, ok := info.Sys().(*syscall.Stat_t); ok && stat.Ctimespec.Sec != 0 {
		return artifactFileChangeTime{stat.Ctimespec.Sec, stat.Ctimespec.Nsec}, true
	}
	return artifactFileChangeTime{}, false
}
