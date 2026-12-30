//go:build (!darwin && !linux && !windows) || ios

package pager

import "os"

func detectIOProfile(*os.File) IOProfile { return IOProfileDefault }
