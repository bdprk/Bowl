//go:build !linux

package ext4blk

import "os"

func openDeltaFile(path string, flag int, perm os.FileMode, _ bool) (*os.File, error) {
	return os.OpenFile(path, flag, perm)
}

func createTempDeltaFile(dir, prefix string, _ bool) (*os.File, error) {
	return os.CreateTemp(dir, prefix+"-*.delta")
}
