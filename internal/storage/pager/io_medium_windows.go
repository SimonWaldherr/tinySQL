//go:build windows

package pager

import (
	"encoding/binary"
	"os"
	"strings"

	"golang.org/x/sys/windows"
)

// Resolve the open file's volume, including mounted folders and junctions.
// Network shares lack volume GUIDs. Query the redirector on the same handle
// so a share mapped to a drive letter is still recognized.
func detectIOProfile(file *os.File) IOProfile {
	raw, err := file.SyscallConn()
	if err != nil {
		return IOProfileDefault
	}
	var volume string
	var remote bool
	if err := raw.Control(func(fd uintptr) {
		h := windows.Handle(fd)
		volume = windowsVolumeName(h)
		if volume == "" {
			// FILE_REMOTE_PROTOCOL_INFO starts with two USHORTs and a
			// ULONG protocol identifier. Local handles have no protocol.
			var info [128]byte
			err := windows.GetFileInformationByHandleEx(h, windows.FileRemoteProtocolInfo, &info[0], uint32(len(info)))
			remote = err == nil && binary.LittleEndian.Uint32(info[4:]) != 0
		}
	}); err != nil {
		return IOProfileDefault
	}
	if remote {
		return IOProfileNetwork
	}
	if volume == "" {
		return IOProfileDefault
	}

	// A zero access mask requests a metadata handle. Ignore unsupported
	// controls and access restrictions without changing how the DB is opened.
	name, err := windows.UTF16PtrFromString(volume)
	if err != nil {
		return IOProfileDefault
	}
	h, err := windows.CreateFile(name, 0, windows.FILE_SHARE_READ|windows.FILE_SHARE_WRITE|windows.FILE_SHARE_DELETE, nil, windows.OPEN_EXISTING, 0, 0)
	if err != nil {
		return IOProfileDefault
	}
	defer func() { _ = windows.CloseHandle(h) }()
	const (
		storageDeviceProperty            = 0
		storageDeviceSeekPenaltyProperty = 7
	)
	var device [1024]byte
	var seek [12]byte
	return windowsStorageProfile(
		windowsStorageProperty(h, storageDeviceProperty, device[:]),
		windowsStorageProperty(h, storageDeviceSeekPenaltyProperty, seek[:]),
	)
}

func windowsVolumeName(h windows.Handle) string {
	const flags = 0x1 | 0x8 // VOLUME_NAME_GUID | FILE_NAME_OPENED
	path := make([]uint16, 260)
	n, err := windows.GetFinalPathNameByHandle(h, &path[0], uint32(len(path)), flags)
	if err == nil && n >= uint32(len(path)) && n <= 32768 {
		path = make([]uint16, n)
		n, err = windows.GetFinalPathNameByHandle(h, &path[0], uint32(len(path)), flags)
	}
	if err != nil || n >= uint32(len(path)) {
		return ""
	}
	// A trailing backslash would open the root directory of the volume.
	const prefix = `\\?\Volume{`
	tail, ok := strings.CutPrefix(windows.UTF16ToString(path[:n]), prefix)
	if !ok || len(tail) < 38 || tail[36:38] != `}\` {
		return ""
	}
	return prefix + tail[:37]
}

func windowsStorageProperty(h windows.Handle, property uint32, out []byte) []byte {
	const ioctlStorageQueryProperty = 0x002d1400
	var query [12]byte // STORAGE_PROPERTY_QUERY with PropertyStandardQuery
	binary.LittleEndian.PutUint32(query[:], property)
	var n uint32
	if err := windows.DeviceIoControl(h, ioctlStorageQueryProperty, &query[0], uint32(len(query)), &out[0], uint32(len(out)), &n, nil); err != nil || n > uint32(len(out)) {
		return nil
	}
	return out[:n]
}

func windowsStorageProfile(device, seek []byte) IOProfile {
	// Both descriptors begin with DWORD Version (fixed struct size)
	// and DWORD Size (including any variable-length data).
	valid := func(data []byte, minSize uint32) bool {
		if uint32(len(data)) < minSize {
			return false
		}
		version, size := binary.LittleEndian.Uint32(data), binary.LittleEndian.Uint32(data[4:])
		return version >= minSize && version <= size && size <= uint32(len(data))
	}
	if valid(device, 32) {
		switch binary.LittleEndian.Uint32(device[28:]) { // STORAGE_DEVICE_DESCRIPTOR.BusType
		case 17: // BusTypeNvme
			return IOProfileNVMe
		case 9, 20: // BusTypeiScsi, BusTypeNvmeof
			return IOProfileNetwork
		}
	}
	if valid(seek, 9) {
		switch seek[8] { // DEVICE_SEEK_PENALTY_DESCRIPTOR.IncursSeekPenalty
		case 0:
			return IOProfileSSD
		case 1:
			return IOProfileHDD
		}
	}
	return IOProfileDefault
}
