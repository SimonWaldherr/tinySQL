//go:build arm64 && gc && !purego

package pager

import (
	"math/rand"
	"testing"

	"golang.org/x/sys/cpu"
)

func TestVerifyPageGroup(t *testing.T) {
	if !cpu.ARM64.HasCRC32 {
		t.Skip("CRC32C unavailable")
	}
	r := rand.New(rand.NewSource(42))
	for size := MinPageSize; size <= MaxPageSize; size *= 2 {
		buf := make([]byte, 4*size+1)[1:]
		for i := range buf {
			buf[i] = byte(r.Intn(256))
		}
		for off := 0; off < len(buf); off += size {
			SetPageCRC(buf[off : off+size])
		}
		if !verifyPageGroup(buf, size) || verifyPageGroup(buf[:len(buf)-1], size) {
			t.Fatalf("group length check for %d byte pages", size)
		}
		for off := 0; off < len(buf); off += size {
			for _, pos := range []int{0, 15, 16, 19, 20, 31, 32, size - 1} {
				buf[off+pos] ^= 0x80
				if verifyPageGroup(buf, size) {
					t.Fatalf("corruption accepted at byte %d on page %d of size %d", pos, off/size, size)
				}
				buf[off+pos] ^= 0x80
			}
		}
	}
}
