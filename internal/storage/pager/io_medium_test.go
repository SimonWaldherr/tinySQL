package pager

import (
	"os"
	"path/filepath"
	"testing"
)

func TestIOProfileSelection(t *testing.T) {
	path := filepath.Join(t.TempDir(), "device.db")
	w, err := OpenPager(PagerConfig{DBPath: path})
	if err != nil {
		t.Fatal(err)
	}
	want := detectIOProfile(w.file)
	if want == IOProfileAuto || want != w.profile {
		t.Errorf("effective profile %q, device %q", w.profile, want)
	}
	t.Logf("automatic profile for temporary database: %q", w.profile)
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ hint, effective IOProfile }{
		{" AUTO ", want}, {"", want}, {"default", IOProfileDefault},
		{IOProfileNetwork, IOProfileNetwork}, {IOProfileHDD, IOProfileHDD}, {IOProfileNVMe, IOProfileNVMe}, {IOProfileSSD, IOProfileSSD},
	} {
		p, err := OpenPager(PagerConfig{DBPath: path, ReadOnly: true, IOProfile: tc.hint})
		if err != nil {
			t.Fatal(err)
		}
		if p.profile != tc.effective || p.limits != profileLimits(tc.effective, p.pageSize, p.pool.maxPages) {
			t.Errorf("%q resolved as %q with limits %+v", tc.hint, p.profile, p.limits)
		}
		if err := p.Close(); err != nil {
			t.Fatal(err)
		}
	}
	file, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}
	if got := detectIOProfile(file); got != IOProfileDefault {
		t.Fatalf("unavailable metadata: %q", got)
	}
}
