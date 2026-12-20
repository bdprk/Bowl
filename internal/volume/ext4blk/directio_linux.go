//go:build linux

package ext4blk

import (
	"os"

	"golang.org/x/sys/unix"
)

func openDeltaFile(path string, flag int, perm os.FileMode, directIO bool) (*os.File, error) {
	if directIO {
		flag |= unix.O_DIRECT
	}
	return os.OpenFile(path, flag, perm)
}

func createTempDeltaFile(dir, prefix string, directIO bool) (*os.File, error) {
	f, err := os.CreateTemp(dir, prefix+"-*.delta")
	if err != nil {
		return nil, err
	}
	if !directIO {
		return f, nil
	}
	if err := setDirectIOFlag(f); err != nil {
		name := f.Name()
		_ = f.Close()
		_ = os.Remove(name)
		return nil, err
	}
	return f, nil
}

func setDirectIOFlag(f *os.File) error {
	rc, err := f.SyscallConn()
	if err != nil {
		return err
	}
	var setErr error
	if ctrlErr := rc.Control(func(fd uintptr) {
		flags, err := unix.FcntlInt(fd, unix.F_GETFL, 0)
		if err != nil {
			setErr = err
			return
		}
		if _, err := unix.FcntlInt(fd, unix.F_SETFL, flags|unix.O_DIRECT); err != nil {
			setErr = err
		}
	}); ctrlErr != nil {
		return ctrlErr
	}
	return setErr
}
