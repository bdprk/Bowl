//go:build linux

package egress

import (
	"context"
	"fmt"
	"net/netip"
	"os"
	"path/filepath"
	"sync"
	"unsafe"

	"golang.org/x/sys/unix"
)

type ifreqFlags struct {
	Name  [unix.IFNAMSIZ]byte
	Flags uint16
	_     [22]byte
}

type ifreqAddr struct {
	Name [unix.IFNAMSIZ]byte
	Addr unix.RawSockaddrInet4
	_    [8]byte
}

type tapEntry struct {
	alloc NetworkAllocation
}

type LinuxTAPIsolator struct {
	prefix    string
	allocator *SubnetAllocator

	mu      sync.Mutex
	entries map[string]tapEntry
}

func NewTAPIsolator(opts TAPIsolatorOptions) (NetIsolator, error) {
	prefix := opts.NamePrefix
	if prefix == "" {
		prefix = DefaultTAPNamePrefix
	}
	if len(prefix) > 8 {
		return nil, fmt.Errorf("%w: TAP name prefix %q exceeds 8 characters", ErrInvalidInput, prefix)
	}
	alloc, err := NewSubnetAllocator(opts.BaseCIDR)
	if err != nil {
		return nil, err
	}
	return &LinuxTAPIsolator{
		prefix:    prefix,
		allocator: alloc,
		entries:   make(map[string]tapEntry),
	}, nil
}

func (t *LinuxTAPIsolator) Setup(ctx context.Context, sandboxID string) (NetworkAllocation, error) {
	if ctx == nil {
		return NetworkAllocation{}, ErrNilContext
	}
	slot, alloc, err := t.allocator.Allocate(sandboxID)
	if err != nil {
		return NetworkAllocation{}, err
	}
	devName := fmt.Sprintf("%s%d", t.prefix, slot)
	alloc.DeviceName = devName

	if err := createPersistentTAP(devName); err != nil {
		t.allocator.Release(sandboxID)
		return NetworkAllocation{}, err
	}
	if err := configureTAPInterface(devName, alloc.HostIP); err != nil {
		_ = destroyPersistentTAP(devName)
		t.allocator.Release(sandboxID)
		return NetworkAllocation{}, err
	}
	if err := disableInterfaceForwarding(devName); err != nil {
		_ = destroyPersistentTAP(devName)
		t.allocator.Release(sandboxID)
		return NetworkAllocation{}, err
	}

	t.mu.Lock()
	t.entries[sandboxID] = tapEntry{alloc: alloc}
	t.mu.Unlock()
	return alloc, nil
}

func (t *LinuxTAPIsolator) Teardown(ctx context.Context, sandboxID string) error {
	if ctx == nil {
		return ErrNilContext
	}
	t.mu.Lock()
	entry, ok := t.entries[sandboxID]
	if ok {
		delete(t.entries, sandboxID)
	}
	t.mu.Unlock()

	if !ok {
		return nil
	}
	err := destroyPersistentTAP(entry.alloc.DeviceName)
	t.allocator.Release(sandboxID)
	return err
}

func (t *LinuxTAPIsolator) Close() error {
	t.mu.Lock()
	snapshot := make(map[string]tapEntry, len(t.entries))
	for k, v := range t.entries {
		snapshot[k] = v
	}
	clear(t.entries)
	t.mu.Unlock()

	var firstErr error
	for id, entry := range snapshot {
		if err := destroyPersistentTAP(entry.alloc.DeviceName); err != nil && firstErr == nil {
			firstErr = err
		}
		t.allocator.Release(id)
	}
	return firstErr
}

func createPersistentTAP(devName string) error {
	fd, err := unix.Open("/dev/net/tun", unix.O_RDWR|unix.O_CLOEXEC, 0)
	if err != nil {
		return fmt.Errorf("egress: open /dev/net/tun: %w", err)
	}
	defer unix.Close(fd)

	var ifr ifreqFlags
	copy(ifr.Name[:], devName)
	ifr.Flags = unix.IFF_TAP | unix.IFF_NO_PI

	if err := ioctlPtr(fd, unix.TUNSETIFF, unsafe.Pointer(&ifr)); err != nil {
		return fmt.Errorf("egress: TUNSETIFF %s: %w", devName, err)
	}
	if err := unix.IoctlSetInt(fd, unix.TUNSETPERSIST, 1); err != nil {
		return fmt.Errorf("egress: TUNSETPERSIST %s: %w", devName, err)
	}
	return nil
}

func destroyPersistentTAP(devName string) error {
	fd, err := unix.Open("/dev/net/tun", unix.O_RDWR|unix.O_CLOEXEC, 0)
	if err != nil {
		return fmt.Errorf("egress: open /dev/net/tun for teardown: %w", err)
	}
	defer unix.Close(fd)

	var ifr ifreqFlags
	copy(ifr.Name[:], devName)
	ifr.Flags = unix.IFF_TAP | unix.IFF_NO_PI

	if err := ioctlPtr(fd, unix.TUNSETIFF, unsafe.Pointer(&ifr)); err != nil {
		return fmt.Errorf("egress: attach %s for teardown: %w", devName, err)
	}
	if err := unix.IoctlSetInt(fd, unix.TUNSETPERSIST, 0); err != nil {
		return fmt.Errorf("egress: clear TUNSETPERSIST %s: %w", devName, err)
	}
	return nil
}

func configureTAPInterface(devName, hostIP string) error {
	addr, err := netip.ParseAddr(hostIP)
	if err != nil || !addr.Is4() {
		return fmt.Errorf("%w: invalid IPv4 host IP %q", ErrInvalidInput, hostIP)
	}
	sock, err := unix.Socket(unix.AF_INET, unix.SOCK_DGRAM|unix.SOCK_CLOEXEC, 0)
	if err != nil {
		return fmt.Errorf("egress: open netlink/ioctl socket: %w", err)
	}
	defer unix.Close(sock)

	var addrReq ifreqAddr
	copy(addrReq.Name[:], devName)
	addrReq.Addr = unix.RawSockaddrInet4{
		Family: unix.AF_INET,
		Addr:   addr.As4(),
	}
	if err := ioctlPtr(sock, unix.SIOCSIFADDR, unsafe.Pointer(&addrReq)); err != nil {
		return fmt.Errorf("egress: SIOCSIFADDR %s=%s: %w", devName, hostIP, err)
	}

	var maskReq ifreqAddr
	copy(maskReq.Name[:], devName)
	maskReq.Addr = unix.RawSockaddrInet4{
		Family: unix.AF_INET,
		Addr:   [4]byte{255, 255, 255, 252},
	}
	if err := ioctlPtr(sock, unix.SIOCSIFNETMASK, unsafe.Pointer(&maskReq)); err != nil {
		return fmt.Errorf("egress: SIOCSIFNETMASK %s: %w", devName, err)
	}

	var flagsReq ifreqFlags
	copy(flagsReq.Name[:], devName)
	if err := ioctlPtr(sock, unix.SIOCGIFFLAGS, unsafe.Pointer(&flagsReq)); err != nil {
		return fmt.Errorf("egress: SIOCGIFFLAGS %s: %w", devName, err)
	}
	flagsReq.Flags |= unix.IFF_UP | unix.IFF_RUNNING
	if err := ioctlPtr(sock, unix.SIOCSIFFLAGS, unsafe.Pointer(&flagsReq)); err != nil {
		return fmt.Errorf("egress: SIOCSIFFLAGS %s: %w", devName, err)
	}
	return nil
}

func disableInterfaceForwarding(devName string) error {
	fwdPath := filepath.Join("/proc/sys/net/ipv4/conf", devName, "forwarding")
	if err := os.WriteFile(fwdPath, []byte("0\n"), 0o644); err != nil {
		return fmt.Errorf("egress: disable forwarding on %s: %w", devName, err)
	}
	return nil
}

func ioctlPtr(fd int, req uintptr, arg unsafe.Pointer) error {
	_, _, errno := unix.Syscall(unix.SYS_IOCTL, uintptr(fd), req, uintptr(arg))
	if errno != 0 {
		return errno
	}
	return nil
}
