//go:build darwin && !ios

package pager

import (
	"os"
	"runtime"

	"golang.org/x/sys/unix"
)

// Inspect only the open file descriptor. Local filesystem types do not
// identify the underlying storage, so leave device tuning to the caller.
func detectIOProfile(file *os.File) IOProfile {
	var fs unix.Statfs_t
	err := unix.Fstatfs(int(file.Fd()), &fs)
	runtime.KeepAlive(file)
	if err != nil {
		return IOProfileDefault
	}
	return darwinFilesystemProfile(unix.ByteSliceToString(fs.Fstypename[:]))
}

func darwinFilesystemProfile(name string) IOProfile {
	switch name {
	case "nfs", "smbfs", "afpfs", "webdav":
		return IOProfileNetwork
	default:
		return IOProfileDefault
	}
}
