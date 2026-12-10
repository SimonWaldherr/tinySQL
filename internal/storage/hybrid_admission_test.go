package storage

import "testing"

func TestHybridOversizedLoadPreservesResidentTables(t *testing.T) {
	for _, mode := range []StorageMode{ModeHybrid, ModeIndex} {
		t.Run(mode.String(), func(t *testing.T) {
			small := makeTestTable("small", 50)
			large := makeTestTable("large", 500)
			budget := EstimateTableSize(small) * 2
			backend, err := NewHybridBackend(t.TempDir(), budget, false, mode)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				if err := backend.Close(); err != nil {
					t.Error(err)
				}
			})
			// Write the oversized table first so the test isolates read-side
			// admission while the small table is already cached.
			for _, table := range []*Table{large, small} {
				if err := backend.SaveTable("default", table); err != nil {
					t.Fatal(err)
				}
			}
			before := backend.pool.GetStats()
			loaded, err := backend.LoadTable("default", large.Name)
			if err != nil || loaded == nil || len(loaded.Rows) != len(large.Rows) {
				t.Fatalf("load oversized table: %v", err)
			}
			resident, err := backend.LoadTable("default", small.Name)
			if err != nil || resident != small {
				t.Fatalf("small table should still be resident: %v", err)
			}
			after := backend.pool.GetStats()
			if after.EvictionCount != before.EvictionCount || after.MemoryUsed != before.MemoryUsed {
				t.Errorf("oversized load: %d new evictions, memory usage changed from %d to %d bytes",
					after.EvictionCount-before.EvictionCount, before.MemoryUsed, after.MemoryUsed)
			}
			if after.AdmissionRejects != before.AdmissionRejects+1 || after.LargestRejectedBytes <= budget {
				t.Errorf("oversized load: %d new refusals, largest rejected size = %d bytes, budget = %d",
					after.AdmissionRejects-before.AdmissionRejects, after.LargestRejectedBytes, budget)
			}
			if got := backend.loadCount.Load(); got != 1 {
				t.Errorf("loaded %d tables from disk, want 1", got)
			}
		})
	}
}

func BenchmarkHybridOversizedRead(b *testing.B) {
	large := benchTable("large", 11_000)
	hot := []*Table{
		benchTable("hot_a", 2200),
		benchTable("hot_b", 2200),
		benchTable("hot_c", 2200),
		benchTable("hot_d", 2200),
	}
	var workingSet int64
	for _, table := range hot {
		workingSet += EstimateTableSize(table)
	}
	backend, err := NewHybridBackend(b.TempDir(), workingSet*6/5, false, ModeHybrid)
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() {
		if err := backend.Close(); err != nil {
			b.Error(err)
		}
	})
	for _, table := range append([]*Table{large}, hot...) {
		if err := backend.SaveTable("default", table); err != nil {
			b.Fatal(err)
		}
	}

	loads := backend.loadCount.Load()
	evictions := backend.pool.GetStats().EvictionCount
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		if _, err := backend.LoadTable("default", large.Name); err != nil {
			b.Fatal(err)
		}
		for _, table := range hot {
			if _, err := backend.LoadTable("default", table.Name); err != nil {
				b.Fatal(err)
			}
		}
	}
	b.StopTimer()
	b.ReportMetric(float64(backend.loadCount.Load()-loads)/float64(b.N), "disk-decodes/op")
	b.ReportMetric(float64(backend.pool.GetStats().EvictionCount-evictions)/float64(b.N), "evictions/op")
}
