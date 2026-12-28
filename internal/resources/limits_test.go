package resources

import (
	"runtime"
	"testing"
)

func TestWorkersRespectsRuntime(t *testing.T) {
	prev := workerLimit
	procs := runtime.GOMAXPROCS(4)
	t.Cleanup(func() { workerLimit = prev; runtime.GOMAXPROCS(procs) })
	for _, tc := range []struct{ cap, want int }{{0, 4}, {-1, 4}, {1, 1}, {2, 2}, {16, 4}} {
		workerLimit = tc.cap
		if got := Workers(); got != tc.want {
			t.Fatalf("cap %d: got %d workers, want %d", tc.cap, got, tc.want)
		}
	}
	runtime.GOMAXPROCS(1)
	if n := Workers(); n != 1 {
		t.Fatalf("after quota change: got %d workers", n)
	}
}
