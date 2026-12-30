package main

import (
	"fmt"
	"unsafe"

	"golang.org/x/sys/windows"
)

var getProcessMemoryInfo = windows.NewLazySystemDLL("psapi.dll").NewProc("GetProcessMemoryInfo")

// PROCESS_MEMORY_COUNTERS uses DWORDs followed by eight pointer-sized fields.
type processMemoryCounters struct {
	size, faults               uint32
	peakWorkingSet, workingSet uintptr
	quotaAndPagefile           [6]uintptr
}

func rssMB() string {
	if err := getProcessMemoryInfo.Find(); err != nil {
		return "rss n/a"
	}
	var m processMemoryCounters
	m.size = uint32(unsafe.Sizeof(m))
	ok, _, _ := getProcessMemoryInfo.Call(uintptr(windows.CurrentProcess()), uintptr(unsafe.Pointer(&m)), uintptr(m.size))
	if ok == 0 {
		return "rss n/a"
	}
	return fmt.Sprintf("RSS %.0f MiB (peak %.0f MiB)", float64(m.workingSet)/(1<<20), float64(m.peakWorkingSet)/(1<<20))
}
