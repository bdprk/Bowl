//go:build !linux

package mount

import (
	"syscall"

	"golang.org/x/sys/unix"
)

const errnoNoData = syscall.Errno(unix.ENOATTR)
