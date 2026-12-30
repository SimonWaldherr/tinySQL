//go:build !darwin && !linux && !js && !wasm && !baremetal

package tileartifact

import "os"

func artifactChangeTime(os.FileInfo) (artifactFileChangeTime, bool) {
	return artifactFileChangeTime{}, false
}
