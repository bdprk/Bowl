package mount

import (
	"context"
	"errors"
	"strings"
	"syscall"

	"github.com/starsrc/bowl/internal/control/api"
	"github.com/starsrc/bowl/internal/control/client"
)

func ToErrno(err error) syscall.Errno {
	if err == nil {
		return 0
	}
	if errors.Is(err, context.Canceled) {
		return syscall.EINTR
	}
	var sysErrno syscall.Errno
	if errors.As(err, &sysErrno) {
		return sysErrno
	}
	var apiErr *client.APIError
	if errors.As(err, &apiErr) {
		if errno, ok := parseErrnoName(apiErr.Errno); ok {
			return errno
		}
		if apiErr.StatusCode >= 500 {
			return syscall.EIO
		}
		switch apiErr.Code {
		case api.CodeNotFound:
			return syscall.ENOENT
		case api.CodeAlreadyExists:
			return syscall.EEXIST
		case api.CodeQuotaExceeded:
			return syscall.EDQUOT
		case api.CodeInvalidInput:
			return syscall.EINVAL
		case api.CodeForbidden:
			return syscall.EACCES
		case api.CodeUnsupported:
			return syscall.ENOTSUP
		case api.CodeConflict, api.CodeMountActive:
			return syscall.EBUSY
		case api.CodeInternal, api.CodeUpstreamError:
			return syscall.EIO
		}
		return syscall.EIO
	}
	return syscall.EIO
}

func parseErrnoName(name string) (syscall.Errno, bool) {
	switch strings.ToUpper(strings.TrimSpace(name)) {
	case "ENOENT":
		return syscall.ENOENT, true
	case "ENODATA", "ENOATTR":
		return errnoNoData, true
	case "EEXIST":
		return syscall.EEXIST, true
	case "ENOTDIR":
		return syscall.ENOTDIR, true
	case "EISDIR":
		return syscall.EISDIR, true
	case "ENOTEMPTY":
		return syscall.ENOTEMPTY, true
	case "ELOOP":
		return syscall.ELOOP, true
	case "ENAMETOOLONG":
		return syscall.ENAMETOOLONG, true
	case "EROFS":
		return syscall.EROFS, true
	case "EDQUOT":
		return syscall.EDQUOT, true
	case "EINVAL":
		return syscall.EINVAL, true
	case "ENOSPC":
		return syscall.ENOSPC, true
	case "EACCES":
		return syscall.EACCES, true
	case "EPERM":
		return syscall.EPERM, true
	case "ERANGE":
		return syscall.ERANGE, true
	case "ESTALE":
		return syscall.ESTALE, true
	case "ENOTSUP", "EOPNOTSUPP":
		return syscall.ENOTSUP, true
	case "EXDEV":
		return syscall.EXDEV, true
	case "EBUSY":
		return syscall.EBUSY, true
	case "EMLINK":
		return syscall.EMLINK, true
	case "EIO":
		return syscall.EIO, true
	default:
		return 0, false
	}
}
