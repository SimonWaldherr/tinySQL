//go:build linux

package pager

import (
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"

	"golang.org/x/sys/unix"
)

func detectIOProfile(file *os.File) IOProfile {
	// Use the open file so symlinks and bind mounts resolve to the volume
	// actually serving this database.
	defer runtime.KeepAlive(file)
	fd := int(file.Fd())
	var fs unix.Statfs_t
	if unix.Fstatfs(fd, &fs) != nil {
		return IOProfileDefault
	}
	if linuxNetworkFS(uint32(fs.Type)) {
		return IOProfileNetwork
	}
	var st unix.Stat_t
	if unix.Fstat(fd, &st) != nil {
		return IOProfileDefault
	}
	dev := uint64(st.Dev)
	if unix.Major(dev) == 0 {
		// Anonymous devices include overlay filesystems and tmpfs.
		return IOProfileDefault
	}
	link := fmt.Sprintf("/sys/dev/block/%d:%d", unix.Major(dev), unix.Minor(dev))
	budget := 32
	return linuxBlockProfile(link, &budget)
}

// Some Linux ABIs expose the filesystem magic as a signed 32-bit value.
func linuxNetworkFS(magic uint32) bool {
	switch magic {
	case unix.NFS_SUPER_MAGIC, unix.CIFS_SUPER_MAGIC, unix.SMB_SUPER_MAGIC, unix.SMB2_SUPER_MAGIC,
		unix.CEPH_SUPER_MAGIC, unix.AFS_SUPER_MAGIC, unix.AFS_FS_MAGIC, unix.CODA_SUPER_MAGIC,
		unix.NCP_SUPER_MAGIC, unix.V9FS_MAGIC:
		return true
	}
	return false
}

// Both /sys/dev/block entries and the devices in a stacked volume's
// slaves directory are sysfs links. Bound the total work across branches.
func linuxBlockProfile(link string, budget *int) IOProfile {
	if *budget == 0 {
		return IOProfileDefault
	}
	*budget--
	device, err := os.Readlink(link)
	if err != nil {
		return IOProfileDefault
	}
	if !filepath.IsAbs(device) {
		device = filepath.Join(filepath.Dir(link), device)
	}
	// Partitions share the queue of the containing disk.
	if _, err := os.Stat(filepath.Join(device, "partition")); err == nil {
		device = filepath.Dir(device)
	} else if !os.IsNotExist(err) {
		return IOProfileDefault
	}
	name := filepath.Base(device)
	if strings.HasPrefix(name, "nbd") || strings.HasPrefix(name, "rbd") {
		return IOProfileNetwork
	}
	dir := filepath.Join(device, "slaves")
	children, err := os.Open(dir)
	if err != nil {
		return IOProfileDefault
	}
	names, err := children.Readdirnames(*budget + 1)
	_ = children.Close()
	if (err != nil && err != io.EOF) || len(names) > *budget {
		return IOProfileDefault
	}
	if len(names) != 0 {
		// An aggregate rotational flag can hide unlike members of a
		// software RAID or device-mapper volume. Require agreement.
		var profile IOProfile
		for i, child := range names {
			p := linuxBlockProfile(filepath.Join(dir, child), budget)
			if p == IOProfileDefault || (i != 0 && p != profile) {
				return IOProfileDefault
			}
			profile = p
		}
		return profile
	}
	if strings.Contains(device, "/virtual/block/") {
		// A loop device or RAM disk can advertise a synthetic queue.
		return IOProfileDefault
	}
	flag, err := os.ReadFile(filepath.Join(device, "queue", "rotational"))
	if err != nil {
		return IOProfileDefault
	}
	switch strings.TrimSpace(string(flag)) {
	case "1":
		return IOProfileHDD
	case "0":
		if strings.HasPrefix(name, "nvme") {
			// A fabrics namespace can advertise the same queue as a
			// local PCIe drive while every request crosses a network.
			transport, _ := os.ReadFile(filepath.Join(device, "device", "transport"))
			switch strings.TrimSpace(string(transport)) {
			case "tcp", "rdma", "fc":
				return IOProfileNetwork
			case "loop":
				return IOProfileDefault
			}
			return IOProfileNVMe
		}
		return IOProfileSSD
	default:
		return IOProfileDefault
	}
}
