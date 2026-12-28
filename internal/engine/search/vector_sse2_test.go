//go:build amd64 || (386 && 386.sse2)

package search

import (
	"slices"
	"testing"
)

func TestVectorAccumulateSSE2(t *testing.T) {
	for _, n := range []int{0, 1, 7, 8, 15, 16, 17, 23, 24, 31, 32, 33, 96, 385, 768} {
		// Check the whole backing array, including guards. Positive shifts
		// exercise forward dependencies between successive additions.
		for _, shift := range []int{-3, -1, 0, 1, 2, 3, 7, 8, n + 1, n + 2} {
			dst, src := 5+shift, 5
			values := randomVec(2*n+16, 1)
			want := slices.Clone(values)
			naiveAccumulate(want[dst:dst+n], want[src:src+n])
			VectorAccumulate(values[dst:dst+n], values[src:src+n])
			if !slices.Equal(values, want) {
				t.Fatalf("accumulation differs for n=%d, shift=%d", n, shift)
			}
		}
	}
}

func TestSSE2DistanceTails(t *testing.T) {
	for n := 0; n <= 65; n++ {
		a, b := make([]float64, n+1), make([]float64, n+1)
		for i := range a {
			a[i], b[i] = float64(i%13-6)/8, float64(i%9-4)/4
		}
		for _, x := range [][]float64{a[:n], a[1 : 1+n]} {
			for _, y := range [][]float64{b[:n], b[1 : 1+n]} {
				if vectorDotSSE2(x, y) != VectorDotUnrolled(x, y) ||
					vectorL2SquaredSSE2(x, y) != VectorL2SquaredUnrolled(x, y) ||
					vectorL1SSE2(x, y) != VectorL1Unrolled(x, y) {
					t.Fatalf("SSE2 mismatch at %d coordinates", n)
				}
			}
		}
	}
}
