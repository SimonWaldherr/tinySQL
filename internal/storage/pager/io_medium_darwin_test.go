//go:build darwin && !ios

package pager

import "testing"

func TestDarwinFilesystemProfile(t *testing.T) {
	for _, name := range []string{"apfs", "hfs", "exfat", "unknown", ""} {
		if got := darwinFilesystemProfile(name); got != IOProfileDefault {
			t.Errorf("filesystem %q selected device-specific profile %q", name, got)
		}
	}
	for _, name := range []string{"nfs", "smbfs", "afpfs", "webdav"} {
		if got := darwinFilesystemProfile(name); got != IOProfileNetwork {
			t.Errorf("filesystem %q selected %q, want network", name, got)
		}
	}
}
