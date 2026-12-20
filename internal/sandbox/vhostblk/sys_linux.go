//go:build linux

package vhostblk

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"sync/atomic"
	"time"

	"golang.org/x/sys/unix"
)

const (
	platformSupported = true
	maxControlFDs     = 64
)

func mmapRegion(fd int, offset, length uint64) ([]byte, []byte, error) {
	if length == 0 {
		return nil, nil, fmt.Errorf("%w: zero length", ErrInvalidMemory)
	}
	pageSize := uint64(os.Getpagesize())
	alignedOffset := offset &^ (pageSize - 1)
	delta := offset - alignedOffset
	mapLen := delta + length
	if mapLen < length || mapLen > uint64(^uint(0)>>1) {
		return nil, nil, fmt.Errorf("%w: mmap length overflow", ErrInvalidMemory)
	}
	raw, err := unix.Mmap(fd, int64(alignedOffset), int(mapLen), unix.PROT_READ|unix.PROT_WRITE, unix.MAP_SHARED)
	if err != nil {
		return nil, nil, err
	}
	return raw, raw[delta : delta+length], nil
}

func munmapRegion(raw []byte) error {
	if len(raw) == 0 {
		return nil
	}
	return unix.Munmap(raw)
}

func closeFD(fd int) {
	if fd >= 0 {
		_ = unix.Close(fd)
	}
}

func closeFDs(fds []int) {
	for _, fd := range fds {
		closeFD(fd)
	}
}

func recvUnixMsg(conn *net.UnixConn, buf []byte) (int, []int, error) {
	oob := make([]byte, unix.CmsgSpace(maxControlFDs*4))
	n, oobn, flags, _, err := conn.ReadMsgUnix(buf, oob)
	var fds []int
	if oobn > 0 {
		cmsgs, parseErr := unix.ParseSocketControlMessage(oob[:oobn])
		if parseErr != nil {
			if err != nil {
				return 0, nil, err
			}
			return 0, nil, fmt.Errorf("%w: parse cmsg: %v", ErrProtocol, parseErr)
		}
		for _, cmsg := range cmsgs {
			if cmsg.Header.Level == unix.SOL_SOCKET && cmsg.Header.Type == unix.SCM_RIGHTS {
				parsed, rerr := unix.ParseUnixRights(&cmsg)
				if rerr != nil {
					closeFDs(fds)
					return 0, nil, fmt.Errorf("%w: parse rights: %v", ErrProtocol, rerr)
				}
				for _, fd := range parsed {
					unix.CloseOnExec(fd)
					fds = append(fds, fd)
				}
			}
		}
	}
	if flags&unix.MSG_CTRUNC != 0 {
		closeFDs(fds)
		return 0, nil, fmt.Errorf("%w: truncated control message", ErrProtocol)
	}
	if err != nil {
		closeFDs(fds)
		return 0, nil, err
	}
	if n == 0 && len(buf) > 0 {
		closeFDs(fds)
		return 0, nil, io.EOF
	}
	return n, fds, nil
}

func sendUnixMsg(conn *net.UnixConn, payload []byte, fds []int) error {
	var oob []byte
	if len(fds) > 0 {
		oob = unix.UnixRights(fds...)
	}
	sent := 0
	for sent < len(payload) || (len(payload) == 0 && len(oob) > 0) {
		n, _, err := conn.WriteMsgUnix(payload[sent:], oob, nil)
		if err != nil {
			return err
		}
		oob = nil
		if n == 0 {
			if len(payload) == 0 {
				return nil
			}
			return io.ErrShortWrite
		}
		sent += n
	}
	return nil
}

func signalEventFD(fd int) error {
	if fd < 0 {
		return nil
	}
	var val [8]byte
	binary.LittleEndian.PutUint64(val[:], 1)
	for {
		_, err := unix.Write(fd, val[:])
		if errors.Is(err, unix.EINTR) {
			continue
		}
		if errors.Is(err, unix.EAGAIN) {
			return nil
		}
		return err
	}
}

type kickWaiter struct {
	kickFile *os.File
	stopped  atomic.Bool

	kickFD int
	stopFD int
}

func newKickWaiter(kickFD int) (*kickWaiter, error) {
	if kickFD < 0 {
		return nil, ErrInvalidArgument
	}
	if dupFD, err := unix.FcntlInt(uintptr(kickFD), unix.F_DUPFD_CLOEXEC, 0); err == nil {
		if err := unix.SetNonblock(dupFD, true); err == nil {
			if f := os.NewFile(uintptr(dupFD), "vhost-kick"); f != nil {
				if err := f.SetReadDeadline(time.Time{}); err == nil {
					return &kickWaiter{
						kickFile: f,
						kickFD:   -1,
						stopFD:   -1,
					}, nil
				}
				_ = f.Close()
			} else {
				closeFD(dupFD)
			}
		} else {
			closeFD(dupFD)
		}
	}

	stopFD, err := unix.Eventfd(0, unix.EFD_NONBLOCK|unix.EFD_CLOEXEC)
	if err != nil {
		return nil, err
	}
	return &kickWaiter{
		kickFD: kickFD,
		stopFD: stopFD,
	}, nil
}

func (w *kickWaiter) stop() {
	if w == nil {
		return
	}
	w.stopped.Store(true)
	if w.kickFile != nil {
		_ = w.kickFile.SetReadDeadline(time.Unix(1, 0))
		return
	}
	if w.stopFD >= 0 {
		_ = signalEventFD(w.stopFD)
	}
}

func (w *kickWaiter) close() {
	if w == nil {
		return
	}
	if w.kickFile != nil {
		_ = w.kickFile.Close()
		w.kickFile = nil
	}
	if w.stopFD >= 0 {
		closeFD(w.stopFD)
		w.stopFD = -1
	}
}

func (w *kickWaiter) wait() (bool, bool, error) {
	if w == nil || w.stopped.Load() {
		return false, true, nil
	}
	if w.kickFile != nil {
		var buf [8]byte
		_, err := w.kickFile.Read(buf[:])
		if err != nil {
			if w.stopped.Load() || errors.Is(err, os.ErrDeadlineExceeded) || errors.Is(err, os.ErrClosed) {
				return false, true, nil
			}
			return false, true, err
		}
		if w.stopped.Load() {
			return false, true, nil
		}
		return true, false, nil
	}

	fds := []unix.PollFd{
		{Fd: int32(w.kickFD), Events: unix.POLLIN},
		{Fd: int32(w.stopFD), Events: unix.POLLIN},
	}
	for {
		n, err := unix.Poll(fds, -1)
		if errors.Is(err, unix.EINTR) {
			continue
		}
		if err != nil {
			return false, false, err
		}
		if n <= 0 {
			continue
		}
		if fds[1].Revents&(unix.POLLIN|unix.POLLERR|unix.POLLHUP|unix.POLLNVAL) != 0 {
			return false, true, nil
		}
		if fds[0].Revents&(unix.POLLERR|unix.POLLHUP|unix.POLLNVAL) != 0 {
			return false, true, nil
		}
		if fds[0].Revents&unix.POLLIN != 0 {
			var buf [8]byte
			for {
				_, rerr := unix.Read(w.kickFD, buf[:])
				if errors.Is(rerr, unix.EINTR) {
					continue
				}
				if rerr != nil && !errors.Is(rerr, unix.EAGAIN) {
					return false, true, rerr
				}
				break
			}
			return true, false, nil
		}
	}
}

func newEventFD() (int, error) {
	return unix.Eventfd(0, unix.EFD_NONBLOCK|unix.EFD_CLOEXEC)
}

func waitEventFD(fd int, timeoutMs int) (uint64, error) {
	fds := []unix.PollFd{
		{Fd: int32(fd), Events: unix.POLLIN},
	}
	for {
		n, err := unix.Poll(fds, timeoutMs)
		if errors.Is(err, unix.EINTR) {
			continue
		}
		if err != nil {
			return 0, err
		}
		if n == 0 {
			return 0, errors.New("vhostblk: eventfd wait timeout")
		}
		var buf [8]byte
		rn, rerr := unix.Read(fd, buf[:])
		if errors.Is(rerr, unix.EINTR) {
			continue
		}
		if rerr != nil {
			return 0, rerr
		}
		if rn != 8 {
			return 0, io.ErrUnexpectedEOF
		}
		return binary.LittleEndian.Uint64(buf[:]), nil
	}
}

func newSharedMemFD(size int) (int, []byte, error) {
	fd, err := unix.MemfdCreate("vhostblk-test", unix.MFD_CLOEXEC)
	if err != nil {
		f, ferr := os.CreateTemp("", "vhostblk-mem-*")
		if ferr != nil {
			return -1, nil, ferr
		}
		_ = os.Remove(f.Name())
		dupFD, derr := unix.FcntlInt(f.Fd(), unix.F_DUPFD_CLOEXEC, 0)
		_ = f.Close()
		if derr != nil {
			return -1, nil, derr
		}
		fd = dupFD
	}
	if err := unix.Ftruncate(fd, int64(size)); err != nil {
		closeFD(fd)
		return -1, nil, err
	}
	raw, _, err := mmapRegion(fd, 0, uint64(size))
	if err != nil {
		closeFD(fd)
		return -1, nil, err
	}
	return fd, raw, nil
}
