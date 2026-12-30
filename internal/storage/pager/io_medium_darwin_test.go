//go:build darwin && !ios

package pager

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestDarwinDiskInfo(t *testing.T) {
	for name, ok := range map[string]bool{"/dev/disk5": true, "/dev/disk3s1s1": true, "/dev/disk": false, "/dev/disk3ss4": false, "/dev/disk2s": false, "/dev/disk0/../../tmp": false, "server:/storage": false} {
		if darwinDiskName(name) != ok {
			t.Errorf("unexpected device classification for %q", name)
		}
	}
	const solid = "<key>SolidState</key><true/>"
	for _, tc := range []struct {
		data string
		want IOProfile
	}{
		{solid, IOProfileSSD},
		{"<key>BusProtocol</key><string>NVMe</string>", IOProfileNVMe},
		{"<key>BusProtocol</key><string>NVMe</string><key>SolidState</key><false/>", IOProfileDefault},
		{solid + "<key>BusProtocol</key>", IOProfileDefault},
		{solid + "<key>BusProtocol</key><string>Apple Fabric</string><key>DeviceTreePath</key><string>IODeviceTree:/foo/AppleANS3Controller</string>", IOProfileNVMe},
		{"<key>SolidState</key><false/>", IOProfileHDD},
		{"<key>Other</key><dict>" + solid + "</dict>", IOProfileDefault},
		{solid + "<key>APFSPhysicalStores</key><array><dict/><dict/></array>", IOProfileDefault},
		{solid + "<key>BusProtocol</key><string>Disk Image</string>", IOProfileDefault},
		{solid + "<key>Fusion</key><true/>", IOProfileDefault},
		{"<key>missing", IOProfileDefault},
	} {
		if got := diskInfoProfile([]byte("<plist><dict>" + tc.data + "</dict></plist>")); got != tc.want {
			t.Errorf("%q: got %q, want %q", tc.data, got, tc.want)
		}
	}
}

func TestDarwinVolumeCache(t *testing.T) {
	var c volumeCache
	var calls atomic.Int32
	a := darwinVolume{device: "/dev/disk2s1"}
	read := func(_ string) IOProfile { calls.Add(1); return IOProfileHDD }
	var g sync.WaitGroup
	for range 12 {
		g.Go(func() {
			if c.profile(a, read) != IOProfileHDD {
				t.Error("wrong profile")
			}
		})
	}
	g.Wait()
	if calls.Load() != 1 {
		t.Fatalf("%d probes for one volume", calls.Load())
	}
	c.entries[a].expires = time.Time{}
	if c.profile(a, read) != IOProfileHDD || calls.Load() != 2 {
		t.Fatal("expired entry still in use")
	}
	b := darwinVolume{device: "/dev/disk4"}
	if c.profile(b, func(string) IOProfile { return IOProfileDefault }) != IOProfileDefault || c.profile(b, read) != IOProfileDefault || calls.Load() != 2 {
		t.Fatal("failed probe not cached separately")
	}
}
