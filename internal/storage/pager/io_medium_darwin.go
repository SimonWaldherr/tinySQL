//go:build darwin && !ios

package pager

import (
	"context"
	"encoding/xml"
	"os"
	"os/exec"
	"runtime"
	"strings"
	"sync"
	"time"

	"golang.org/x/sys/unix"
)

func detectIOProfile(file *os.File) IOProfile {
	var fs unix.Statfs_t
	err := unix.Fstatfs(int(file.Fd()), &fs)
	runtime.KeepAlive(file)
	if err != nil {
		return IOProfileDefault
	}
	switch unix.ByteSliceToString(fs.Fstypename[:]) {
	case "nfs", "smbfs", "afpfs", "webdav":
		return IOProfileNetwork
	}
	device := unix.ByteSliceToString(fs.Mntfromname[:])
	if fs.Flags&unix.MNT_LOCAL == 0 || !darwinDiskName(device) {
		return IOProfileDefault
	}
	return macVolumes.profile(darwinVolume{device, fs.Fsid}, readDiskInfo)
}

// Only pass a local BSD device name to diskutil. In particular a network
// mount source can contain a user name, server or share.
func darwinDiskName(device string) bool {
	name, ok := strings.CutPrefix(device, "/dev/disk")
	if !ok || name == "" {
		return false
	}
	digit := false
	for _, r := range name {
		if r >= '0' && r <= '9' {
			digit = true
			continue
		}
		if r != 's' || !digit {
			return false
		}
		digit = false
	}
	return digit
}

type darwinVolume struct {
	device string
	id     unix.Fsid
}

type volumeProbe struct {
	once    sync.Once
	profile IOProfile
	expires time.Time
}

type volumeCache struct {
	mu      sync.Mutex
	entries map[darwinVolume]*volumeProbe
}

var macVolumes volumeCache

// Share a bounded metadata probe across simultaneous opens on one volume.
// A later mount can reuse a device name, so include the filesystem ID and
// expire both successful and unsuccessful probes.
func (c *volumeCache) profile(v darwinVolume, read func(string) IOProfile) IOProfile {
	c.mu.Lock()
	e := c.entries[v]
	if e == nil || time.Now().After(e.expires) {
		if c.entries == nil || len(c.entries) >= 32 {
			c.entries = make(map[darwinVolume]*volumeProbe)
		}
		e = &volumeProbe{expires: time.Now().Add(5 * time.Minute)}
		c.entries[v] = e
	}
	c.mu.Unlock()
	e.once.Do(func() {
		e.profile = read(v.device)
		if e.profile == IOProfileDefault {
			c.mu.Lock()
			e.expires = time.Now().Add(15 * time.Second)
			c.mu.Unlock()
		}
	})
	return e.profile
}

func readDiskInfo(device string) IOProfile {
	ctx, cancel := context.WithTimeout(context.Background(), 400*time.Millisecond)
	defer cancel()
	cmd := exec.CommandContext(ctx, "/usr/sbin/diskutil", "info", "-plist", device)
	cmd.WaitDelay = 50 * time.Millisecond
	data, err := cmd.Output()
	if err != nil {
		return IOProfileDefault
	}
	return diskInfoProfile(data)
}

func diskInfoProfile(data []byte) IOProfile {
	// Interpret only top-level key/value pairs. APFS physical stores
	// and auxiliary volumes can have their own nested properties.
	var plist struct {
		Dict struct {
			Fields []struct {
				XMLName xml.Name
				Text    string     `xml:",chardata"`
				Stores  []struct{} `xml:"dict"`
			} `xml:",any"`
		} `xml:"dict"`
	}
	if xml.Unmarshal(data, &plist) != nil {
		return IOProfileDefault
	}
	var solid, bus, path string
	fields := plist.Dict.Fields
	if len(fields)%2 != 0 {
		return IOProfileDefault
	}
	for i := 0; i < len(fields); i += 2 {
		k, v := fields[i], fields[i+1]
		if k.XMLName.Local != "key" {
			return IOProfileDefault
		}
		switch k.Text {
		case "BusProtocol":
			bus = v.Text
		case "SolidState":
			solid = v.XMLName.Local
		case "DeviceTreePath":
			path = v.Text
		case "APFSPhysicalStores":
			if len(v.Stores) > 1 {
				return IOProfileDefault
			}
		case "Fusion", "FusionDrive":
			if v.XMLName.Local == "true" {
				return IOProfileDefault
			}
		}
	}
	switch bus {
	case "Disk Image", "Virtual Interface":
		return IOProfileDefault
	case "NVMe", "NVM Express":
		if solid == "false" {
			return IOProfileDefault
		}
		return IOProfileNVMe
	case "Apple Fabric":
		if solid == "true" && strings.Contains(path, "/AppleANS") && strings.HasSuffix(path, "Controller") {
			return IOProfileNVMe
		}
	}
	switch solid {
	case "true":
		return IOProfileSSD
	case "false":
		return IOProfileHDD
	}
	return IOProfileDefault
}
