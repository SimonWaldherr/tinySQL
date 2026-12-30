//go:build windows

package pager

import (
	"encoding/binary"
	"testing"
)

func TestWindowsStorageProfile(t *testing.T) {
	descriptor := func(size int) []byte {
		b := make([]byte, size)
		binary.LittleEndian.PutUint32(b, uint32(size))
		binary.LittleEndian.PutUint32(b[4:], uint32(size))
		return b
	}
	device := func(bus uint32) []byte {
		d := descriptor(40)
		binary.LittleEndian.PutUint32(d[28:], bus)
		return d
	}
	seek := func(value byte) []byte {
		s := descriptor(12)
		s[8] = value
		return s
	}
	for _, tc := range []struct {
		name         string
		device, seek []byte
		want         IOProfile
	}{
		{"nvme", device(17), seek(0), IOProfileNVMe},
		{"iscsi", device(9), seek(1), IOProfileNetwork},
		{"nvmeof", device(20), nil, IOProfileNetwork},
		{"usb-hard-disk", device(7), seek(1), IOProfileHDD},
		{"sata-flash", device(11), seek(0), IOProfileSSD},
		{"seek-only", nil, seek(1), IOProfileHDD},
		{"unknown", nil, nil, IOProfileDefault},
		{"usb-unspecified", device(7), nil, IOProfileDefault},
		{"short-device", device(17)[:31], nil, IOProfileDefault},
		{"truncated-seek", nil, seek(0)[:9], IOProfileDefault},
		{"invalid-seek", nil, seek(2), IOProfileDefault},
		{"zero-header", nil, make([]byte, 12), IOProfileDefault},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := windowsStorageProfile(tc.device, tc.seek); got != tc.want {
				t.Fatalf("profile = %q, want %q", got, tc.want)
			}
		})
	}
}
