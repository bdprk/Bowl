//go:build linux

package main

import (
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
)

const (
	ioctlFIFREEZE uint = 0xC0045877
	ioctlFITHAW   uint = 0xC0045878
)

func configureExecCmd(cmd *exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error {
		if cmd.Process == nil {
			return nil
		}
		return unix.Kill(-cmd.Process.Pid, unix.SIGKILL)
	}
	cmd.WaitDelay = 200 * time.Millisecond
}

func freezeFS(mountPath string) error {
	if mountPath == "" {
		mountPath = "/"
	}
	unix.Sync()
	fd, err := unix.Open(mountPath, unix.O_RDONLY|unix.O_CLOEXEC|unix.O_NOATIME, 0)
	if err != nil {
		return fmt.Errorf("open %q: %w", mountPath, err)
	}
	defer unix.Close(fd)
	if err := unix.IoctlSetInt(fd, ioctlFIFREEZE, 0); err != nil {
		return fmt.Errorf("fifreeze %q: %w", mountPath, err)
	}
	return nil
}

func thawFS(mountPath string) error {
	if mountPath == "" {
		mountPath = "/"
	}
	fd, err := unix.Open(mountPath, unix.O_RDONLY|unix.O_CLOEXEC|unix.O_NOATIME, 0)
	if err != nil {
		return fmt.Errorf("open %q: %w", mountPath, err)
	}
	defer unix.Close(fd)
	if err := unix.IoctlSetInt(fd, ioctlFITHAW, 0); err != nil {
		return fmt.Errorf("fithaw %q: %w", mountPath, err)
	}
	return nil
}

type vsockAddr struct {
	cid  uint32
	port uint32
}

func (a vsockAddr) Network() string {
	return "vsock"
}

func (a vsockAddr) String() string {
	return fmt.Sprintf("vsock(%d:%d)", a.cid, a.port)
}

type vsockListener struct {
	file *os.File
	rc   syscall.RawConn
	addr vsockAddr
}

func listenVsock(port uint32) (net.Listener, error) {
	fd, err := unix.Socket(unix.AF_VSOCK, unix.SOCK_STREAM|unix.SOCK_NONBLOCK|unix.SOCK_CLOEXEC, 0)
	if err != nil {
		return nil, fmt.Errorf("socket af_vsock: %w", err)
	}
	sa := &unix.SockaddrVM{
		CID:  unix.VMADDR_CID_ANY,
		Port: port,
	}
	if err := unix.Bind(fd, sa); err != nil {
		_ = unix.Close(fd)
		return nil, fmt.Errorf("bind vsock port %d: %w", port, err)
	}
	if err := unix.Listen(fd, 128); err != nil {
		_ = unix.Close(fd)
		return nil, fmt.Errorf("listen vsock port %d: %w", port, err)
	}
	f := os.NewFile(uintptr(fd), fmt.Sprintf("vsock:%d", port))
	rc, err := f.SyscallConn()
	if err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("vsock syscall conn: %w", err)
	}
	return &vsockListener{
		file: f,
		rc:   rc,
		addr: vsockAddr{cid: unix.VMADDR_CID_ANY, port: port},
	}, nil
}

func (l *vsockListener) Accept() (net.Conn, error) {
	for {
		var (
			nfd       int
			rsa       unix.Sockaddr
			acceptErr error
		)
		err := l.rc.Read(func(fd uintptr) bool {
			nfd, rsa, acceptErr = unix.Accept4(int(fd), unix.SOCK_NONBLOCK|unix.SOCK_CLOEXEC)
			if errors.Is(acceptErr, unix.EAGAIN) || errors.Is(acceptErr, unix.EWOULDBLOCK) || errors.Is(acceptErr, unix.EINTR) {
				return false
			}
			return true
		})
		if err != nil {
			if errors.Is(err, os.ErrClosed) {
				return nil, net.ErrClosed
			}
			return nil, err
		}
		if acceptErr != nil {
			return nil, acceptErr
		}

		vm, ok := rsa.(*unix.SockaddrVM)
		if !ok || !isAllowedVsockCID(vm.CID) {
			_ = unix.Close(nfd)
			continue
		}
		return &vsockConn{
			file:   os.NewFile(uintptr(nfd), "vsock-conn"),
			local:  l.addr,
			remote: vsockAddr{cid: vm.CID, port: vm.Port},
		}, nil
	}
}

func (l *vsockListener) Close() error {
	return l.file.Close()
}

func (l *vsockListener) Addr() net.Addr {
	return l.addr
}

type vsockConn struct {
	file   *os.File
	local  vsockAddr
	remote vsockAddr
}

func (c *vsockConn) Read(b []byte) (int, error) {
	return c.file.Read(b)
}

func (c *vsockConn) Write(b []byte) (int, error) {
	return c.file.Write(b)
}

func (c *vsockConn) Close() error {
	return c.file.Close()
}

func (c *vsockConn) CloseWrite() error {
	rc, err := c.file.SyscallConn()
	if err != nil {
		return err
	}
	var shutdownErr error
	if err := rc.Control(func(fd uintptr) {
		shutdownErr = unix.Shutdown(int(fd), unix.SHUT_WR)
	}); err != nil {
		return err
	}
	return shutdownErr
}

func (c *vsockConn) LocalAddr() net.Addr {
	return c.local
}

func (c *vsockConn) RemoteAddr() net.Addr {
	return c.remote
}

func (c *vsockConn) SetDeadline(t time.Time) error {
	return c.file.SetDeadline(t)
}

func (c *vsockConn) SetReadDeadline(t time.Time) error {
	return c.file.SetReadDeadline(t)
}

func (c *vsockConn) SetWriteDeadline(t time.Time) error {
	return c.file.SetWriteDeadline(t)
}
