//go:build !darwin && !linux && !js && !wasm && !baremetal

package importer

import "os"

func artifactChangeTime(os.FileInfo) (artifactFileChangeTime, bool) {
	return artifactFileChangeTime{}, false
}
