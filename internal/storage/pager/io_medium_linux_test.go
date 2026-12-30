//go:build linux

package pager

import (
	"os"
	"path/filepath"
	"testing"

	"golang.org/x/sys/unix"
)

func TestLinuxNetworkFS(t *testing.T) {
	for _, magic := range []uint32{unix.NFS_SUPER_MAGIC, unix.SMB2_SUPER_MAGIC, unix.CIFS_SUPER_MAGIC, unix.CEPH_SUPER_MAGIC} {
		if !linuxNetworkFS(magic) {
			t.Errorf("missed network filesystem %#x", magic)
		}
	}
	for _, magic := range []uint32{unix.EXT4_SUPER_MAGIC, unix.FUSE_SUPER_MAGIC, unix.TMPFS_MAGIC, unix.OVERLAYFS_SUPER_MAGIC} {
		if linuxNetworkFS(magic) {
			t.Errorf("assumed network filesystem %#x", magic)
		}
	}
}

func TestLinuxBlockProfile(t *testing.T) {
	root := t.TempDir()
	mkdir := func(parts ...string) string {
		t.Helper()
		path := filepath.Join(parts...)
		if err := os.MkdirAll(path, 0755); err != nil {
			t.Fatal(err)
		}
		return path
	}
	write := func(path, value string) {
		t.Helper()
		if err := os.WriteFile(path, []byte(value+"\n"), 0644); err != nil {
			t.Fatal(err)
		}
	}
	link := func(dir, name, device string) string {
		t.Helper()
		target, err := filepath.Rel(dir, device)
		if err != nil {
			t.Fatal(err)
		}
		path := filepath.Join(dir, name)
		if err := os.Symlink(target, path); err != nil {
			t.Fatal(err)
		}
		return path
	}
	disk := func(name, rotational string) string {
		t.Helper()
		device := mkdir(root, "devices", name)
		mkdir(device, "slaves")
		write(filepath.Join(mkdir(device, "queue"), "rotational"), rotational)
		return device
	}
	check := func(path string, want IOProfile) {
		t.Helper()
		budget := 32
		if got := linuxBlockProfile(path, &budget); got != want {
			t.Errorf("%s: got %q, want %q", path, got, want)
		}
	}
	dev := mkdir(root, "dev", "block")
	hdd := disk("block/sda", "1")
	ssd := disk("block/sdb", "0")
	nvme := disk("nvme/nvme0/nvme0n1", "0")
	part := mkdir(nvme, "nvme0n1p2")
	write(filepath.Join(part, "partition"), "2")
	check(link(dev, "8:0", hdd), IOProfileHDD)
	check(link(dev, "8:16", ssd), IOProfileSSD)
	nvmeLink := link(dev, "259:2", part)
	check(nvmeLink, IOProfileNVMe)
	write(filepath.Join(mkdir(nvme, "device"), "transport"), "tcp")
	check(nvmeLink, IOProfileNetwork)
	check(link(dev, "43:0", disk("virtual/block/nbd0", "0")), IOProfileNetwork)
	check(link(dev, "7:0", disk("virtual/block/loop0", "0")), IOProfileDefault)
	check(link(dev, "8:32", disk("block/sdc", "unknown")), IOProfileDefault)
	check(filepath.Join(dev, "missing"), IOProfileDefault)

	// dm-0 -> md0 -> two flash devices. The aggregate flag deliberately
	// disagrees with the members, then a rotating member is added.
	dm := disk("virtual/block/dm-0", "1")
	md := disk("virtual/block/md0", "1")
	volume := link(dev, "253:0", dm)
	check(volume, IOProfileDefault)
	link(filepath.Join(dm, "slaves"), "md0", md)
	link(filepath.Join(md, "slaves"), "sdb", ssd)
	link(filepath.Join(md, "slaves"), "sdd", disk("block/sdd", "0"))
	check(volume, IOProfileSSD)
	budget := 3
	if got := linuxBlockProfile(volume, &budget); got != IOProfileDefault {
		t.Errorf("incomplete probe chose %q", got)
	}
	link(filepath.Join(md, "slaves"), "sda", hdd)
	check(volume, IOProfileDefault)
}
