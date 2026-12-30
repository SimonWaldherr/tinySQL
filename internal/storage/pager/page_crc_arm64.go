//go:build arm64 && gc && !purego

package pager

import "golang.org/x/sys/cpu"

// verifyPageGroup requires four full pages with a 16-byte aligned length.
// A false result defers verification to the ordinary single-page checks.
func verifyPageGroup(data []byte, pageSize int) bool {
	return cpu.ARM64.HasCRC32 && pageSize >= MinPageSize && pageSize <= MaxPageSize &&
		pageSize%16 == 0 && len(data) >= 4*pageSize && verifyFourPageCRCs(&data[0], pageSize)
}

//go:noescape
func verifyFourPageCRCs(data *byte, pageSize int) bool
