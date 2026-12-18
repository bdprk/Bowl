//go:build !linux

package vhostblk

import "net"

const platformSupported = false

func mmapRegion(fd int, offset, length uint64) ([]byte, []byte, error) {
	return nil, nil, ErrUnsupported
}

func munmapRegion(raw []byte) error {
	return nil
}

func closeFD(fd int) {}

func closeFDs(fds []int) {}

func recvUnixMsg(conn *net.UnixConn, buf []byte) (int, []int, error) {
	return 0, nil, ErrUnsupported
}

func sendUnixMsg(conn *net.UnixConn, payload []byte, fds []int) error {
	return ErrUnsupported
}

func signalEventFD(fd int) error {
	return ErrUnsupported
}

type wakeSignal struct{}

func newWakeSignal() (*wakeSignal, error) {
	return nil, ErrUnsupported
}

func (w *wakeSignal) trigger() {}

func (w *wakeSignal) close() {}

func waitKickOrStop(kickFD int, stop *wakeSignal) (bool, bool, error) {
	return false, true, ErrUnsupported
}

func newEventFD() (int, error) {
	return -1, ErrUnsupported
}

func waitEventFD(fd int, timeoutMs int) (uint64, error) {
	return 0, ErrUnsupported
}

func newSharedMemFD(size int) (int, []byte, error) {
	return -1, nil, ErrUnsupported
}
