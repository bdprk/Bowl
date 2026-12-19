//go:build linux

package egress

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"unsafe"

	"github.com/cilium/ebpf"
	"github.com/cilium/ebpf/link"
	"github.com/starsrc/bowl/internal/sandbox/egress/bpf"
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
	alloc       NetworkAllocation
	ifindex     int
	rule        bpf.TapRule
	tcxLink     link.Link
	usingClsact bool
}

type LinuxTAPIsolator struct {
	prefix    string
	ownerUID  int
	ownerGID  int
	allocator *SubnetAllocator
	rulesMap  *ebpf.Map
	prog      *ebpf.Program

	mu      sync.Mutex
	closed  bool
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
	if opts.OwnerUID < 0 || opts.OwnerGID < 0 {
		return nil, fmt.Errorf("%w: TAP owner UID/GID must be >= 0", ErrInvalidInput)
	}
	alloc, err := NewSubnetAllocator(opts.BaseCIDR)
	if err != nil {
		return nil, err
	}

	sweepStaleTAPInterfaces(prefix)

	rulesMap, err := ebpf.NewMap(bpf.RulesMapSpec())
	if err != nil {
		return nil, fmt.Errorf("egress: create eBPF rules map: %w", err)
	}
	prog, err := ebpf.NewProgram(bpf.NewTapGuardProgramSpec(rulesMap.FD()))
	if err != nil {
		_ = rulesMap.Close()
		return nil, fmt.Errorf("egress: load eBPF tap guard program: %w", err)
	}

	return &LinuxTAPIsolator{
		prefix:    prefix,
		ownerUID:  opts.OwnerUID,
		ownerGID:  opts.OwnerGID,
		allocator: alloc,
		rulesMap:  rulesMap,
		prog:      prog,
		entries:   make(map[string]tapEntry),
	}, nil
}

func (t *LinuxTAPIsolator) Setup(ctx context.Context, sandboxID string) (NetworkAllocation, error) {
	if ctx == nil {
		return NetworkAllocation{}, ErrNilContext
	}
	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return NetworkAllocation{}, ErrClosed
	}
	t.mu.Unlock()

	slot, alloc, err := t.allocator.Allocate(sandboxID)
	if err != nil {
		return NetworkAllocation{}, err
	}
	devName := fmt.Sprintf("%s%d", t.prefix, slot)
	alloc.DeviceName = devName

	rule, err := tapRuleFromAllocation(alloc, 0)
	if err != nil {
		t.allocator.Release(sandboxID)
		return NetworkAllocation{}, err
	}

	if err := createPersistentTAP(devName, t.ownerUID, t.ownerGID); err != nil {
		t.allocator.Release(sandboxID)
		return NetworkAllocation{}, err
	}

	var (
		ifindex     int
		mapWritten  bool
		tcxLink     link.Link
		usingClsact bool
	)
	rollback := func() {
		if tcxLink != nil {
			_ = tcxLink.Close()
		} else if usingClsact && ifindex > 0 {
			_ = detachClsact(ifindex)
		}
		if mapWritten && ifindex > 0 {
			_ = t.rulesMap.Delete(uint32(ifindex))
		}
		_ = destroyPersistentTAP(devName)
		t.allocator.Release(sandboxID)
	}

	if err := disableInterfaceIPv6AndForwarding(devName); err != nil {
		rollback()
		return NetworkAllocation{}, err
	}

	iface, err := net.InterfaceByName(devName)
	if err != nil {
		rollback()
		return NetworkAllocation{}, fmt.Errorf("egress: lookup interface %s: %w", devName, err)
	}
	ifindex = iface.Index

	if err := t.rulesMap.Put(uint32(ifindex), rule); err != nil {
		rollback()
		return NetworkAllocation{}, fmt.Errorf("egress: write eBPF rule for %s (ifindex %d): %w", devName, ifindex, err)
	}
	mapWritten = true

	tcxLink, err = link.AttachTCX(link.TCXOptions{
		Interface: ifindex,
		Program:   t.prog,
		Attach:    ebpf.AttachTCXIngress,
	})
	if err != nil {
		if !shouldFallbackToClsact(err) {
			rollback()
			return NetworkAllocation{}, fmt.Errorf("egress: attach TCX on %s: %w", devName, err)
		}
		if err := attachClsactBPF(ifindex, t.prog.FD()); err != nil {
			rollback()
			return NetworkAllocation{}, fmt.Errorf("egress: attach clsact BPF on %s: %w", devName, err)
		}
		usingClsact = true
	}

	if err := configureTAPAddress(devName, alloc.HostIP); err != nil {
		rollback()
		return NetworkAllocation{}, err
	}
	if err := bringInterfaceUp(devName); err != nil {
		rollback()
		return NetworkAllocation{}, err
	}

	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		rollback()
		return NetworkAllocation{}, ErrClosed
	}
	t.entries[sandboxID] = tapEntry{
		alloc:       alloc,
		ifindex:     ifindex,
		rule:        rule,
		tcxLink:     tcxLink,
		usingClsact: usingClsact,
	}
	t.mu.Unlock()
	return alloc, nil
}

func (t *LinuxTAPIsolator) Activate(ctx context.Context, sandboxID string, proxyPort uint16) error {
	if ctx == nil {
		return ErrNilContext
	}
	if sandboxID == "" {
		return fmt.Errorf("%w: sandbox id must not be empty", ErrInvalidInput)
	}
	if proxyPort == 0 {
		return fmt.Errorf("%w: proxy port must not be zero", ErrInvalidInput)
	}

	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closed {
		return ErrClosed
	}
	entry, ok := t.entries[sandboxID]
	if !ok {
		return fmt.Errorf("%w: %s", ErrNotAttached, sandboxID)
	}
	rule := entry.rule
	rule.SetProxyPort(proxyPort)
	if err := t.rulesMap.Put(uint32(entry.ifindex), rule); err != nil {
		return fmt.Errorf("egress: activate eBPF rule for %s (port %d): %w", entry.alloc.DeviceName, proxyPort, err)
	}
	entry.rule = rule
	t.entries[sandboxID] = entry
	return nil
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
	err := t.teardownEntry(entry)
	t.allocator.Release(sandboxID)
	return err
}

func (t *LinuxTAPIsolator) Close() error {
	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return nil
	}
	t.closed = true
	snapshot := make(map[string]tapEntry, len(t.entries))
	for k, v := range t.entries {
		snapshot[k] = v
	}
	clear(t.entries)
	t.mu.Unlock()

	var firstErr error
	for id, entry := range snapshot {
		if err := t.teardownEntry(entry); err != nil && firstErr == nil {
			firstErr = err
		}
		t.allocator.Release(id)
	}
	if t.prog != nil {
		if err := t.prog.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	if t.rulesMap != nil {
		if err := t.rulesMap.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

func (t *LinuxTAPIsolator) teardownEntry(entry tapEntry) error {
	var firstErr error
	if t.rulesMap != nil && entry.ifindex > 0 {
		if err := t.rulesMap.Delete(uint32(entry.ifindex)); err != nil && !errors.Is(err, ebpf.ErrKeyNotExist) {
			firstErr = err
		}
	}
	if entry.tcxLink != nil {
		if err := entry.tcxLink.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	} else if entry.usingClsact && entry.ifindex > 0 {
		if err := detachClsact(entry.ifindex); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	if err := destroyPersistentTAP(entry.alloc.DeviceName); err != nil && firstErr == nil {
		firstErr = err
	}
	return firstErr
}

func tapRuleFromAllocation(alloc NetworkAllocation, proxyPort uint16) (bpf.TapRule, error) {
	hw, err := net.ParseMAC(alloc.GuestMAC)
	if err != nil || len(hw) != 6 {
		return bpf.TapRule{}, fmt.Errorf("%w: invalid guest MAC %q", ErrInvalidInput, alloc.GuestMAC)
	}
	guestIP, err := netip.ParseAddr(alloc.GuestIP)
	if err != nil || !guestIP.Is4() {
		return bpf.TapRule{}, fmt.Errorf("%w: invalid guest IPv4 %q", ErrInvalidInput, alloc.GuestIP)
	}
	hostIP, err := netip.ParseAddr(alloc.HostIP)
	if err != nil || !hostIP.Is4() {
		return bpf.TapRule{}, fmt.Errorf("%w: invalid host IPv4 %q", ErrInvalidInput, alloc.HostIP)
	}
	var mac [6]byte
	copy(mac[:], hw)
	return bpf.NewTapRule(mac, proxyPort, guestIP.As4(), hostIP.As4()), nil
}

func shouldFallbackToClsact(err error) bool {
	return errors.Is(err, unix.ENOSYS) ||
		errors.Is(err, unix.EOPNOTSUPP) ||
		errors.Is(err, unix.EINVAL) ||
		errors.Is(err, ebpf.ErrNotSupported)
}

func sweepStaleTAPInterfaces(prefix string) {
	entries, err := os.ReadDir("/sys/class/net")
	if err != nil {
		return
	}
	for _, entry := range entries {
		name := entry.Name()
		if !isPrefixedSlotName(name, prefix) {
			continue
		}
		_ = destroyPersistentTAP(name)
	}
}

func isPrefixedSlotName(name, prefix string) bool {
	if !strings.HasPrefix(name, prefix) || len(name) <= len(prefix) {
		return false
	}
	for i := len(prefix); i < len(name); i++ {
		if name[i] < '0' || name[i] > '9' {
			return false
		}
	}
	return true
}

func createPersistentTAP(devName string, ownerUID, ownerGID int) error {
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
	if err := applyTAPOwnership(fd, devName, ownerUID, ownerGID, unix.IoctlSetInt); err != nil {
		return err
	}
	if err := unix.IoctlSetInt(fd, unix.TUNSETPERSIST, 1); err != nil {
		return fmt.Errorf("egress: TUNSETPERSIST %s: %w", devName, err)
	}
	return nil
}

func applyTAPOwnership(fd int, devName string, ownerUID, ownerGID int, ioctlSetInt func(int, uint, int) error) error {
	if ownerUID > 0 {
		if err := ioctlSetInt(fd, unix.TUNSETOWNER, ownerUID); err != nil {
			return fmt.Errorf("egress: TUNSETOWNER %s uid=%d: %w", devName, ownerUID, err)
		}
	}
	if ownerGID > 0 {
		if err := ioctlSetInt(fd, unix.TUNSETGROUP, ownerGID); err != nil {
			return fmt.Errorf("egress: TUNSETGROUP %s gid=%d: %w", devName, ownerGID, err)
		}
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

func configureTAPAddress(devName, hostIP string) error {
	addr, err := netip.ParseAddr(hostIP)
	if err != nil || !addr.Is4() {
		return fmt.Errorf("%w: invalid IPv4 host IP %q", ErrInvalidInput, hostIP)
	}
	sock, err := unix.Socket(unix.AF_INET, unix.SOCK_DGRAM|unix.SOCK_CLOEXEC, 0)
	if err != nil {
		return fmt.Errorf("egress: open ioctl socket: %w", err)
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
	return nil
}

func bringInterfaceUp(devName string) error {
	sock, err := unix.Socket(unix.AF_INET, unix.SOCK_DGRAM|unix.SOCK_CLOEXEC, 0)
	if err != nil {
		return fmt.Errorf("egress: open ioctl socket: %w", err)
	}
	defer unix.Close(sock)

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

func disableInterfaceIPv6AndForwarding(devName string) error {
	ipv6Path := filepath.Join("/proc/sys/net/ipv6/conf", devName, "disable_ipv6")
	if err := os.WriteFile(ipv6Path, []byte("1\n"), 0o644); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("egress: disable IPv6 on %s: %w", devName, err)
	}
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

const (
	tcHClsact       uint32 = 0xFFFFFFF1
	tcHClsactHandle uint32 = 0xFFFF0000
	tcHMinIngress   uint32 = 0xFFF2
	tcHClsactIng    uint32 = tcHClsactHandle | tcHMinIngress

	tcaKind         uint16 = 1
	tcaOptions      uint16 = 2
	tcaBpfFD        uint16 = 6
	tcaBpfName      uint16 = 7
	tcaBpfFlags     uint16 = 8
	tcaBpfActDir    uint32 = 1 << 0
	ethPAll         uint16 = 0x0003
	clsactBPFHandle uint32 = 1
	clsactBPFPrio   uint32 = 1
)

func attachClsactBPF(ifindex, progFD int) error {
	nlFD, err := openNetlinkRouteSocket()
	if err != nil {
		return err
	}
	defer unix.Close(nlFD)

	qdiscMsg := buildTCNetlinkMsg(
		unix.RTM_NEWQDISC,
		unix.NLM_F_REQUEST|unix.NLM_F_ACK|unix.NLM_F_EXCL|unix.NLM_F_CREATE,
		1,
		ifindex,
		tcHClsactHandle,
		tcHClsact,
		0,
		encodeNLAttrString(tcaKind, "clsact"),
	)
	if err := sendNetlinkAndWaitAck(nlFD, qdiscMsg); err != nil && !errors.Is(err, unix.EEXIST) {
		return fmt.Errorf("add clsact qdisc: %w", err)
	}

	var opts []byte
	opts = append(opts, encodeNLAttrU32(tcaBpfFD, uint32(progFD))...)
	opts = append(opts, encodeNLAttrString(tcaBpfName, bpf.ProgramName)...)
	opts = append(opts, encodeNLAttrU32(tcaBpfFlags, tcaBpfActDir)...)

	var attrs []byte
	attrs = append(attrs, encodeNLAttrString(tcaKind, "bpf")...)
	attrs = append(attrs, encodeNLAttr(tcaOptions|unix.NLA_F_NESTED, opts)...)

	info := (clsactBPFPrio << 16) | uint32(bpf.Htons(ethPAll))
	filterMsg := buildTCNetlinkMsg(
		unix.RTM_NEWTFILTER,
		unix.NLM_F_REQUEST|unix.NLM_F_ACK|unix.NLM_F_CREATE|unix.NLM_F_REPLACE,
		2,
		ifindex,
		clsactBPFHandle,
		tcHClsactIng,
		info,
		attrs,
	)
	if err := sendNetlinkAndWaitAck(nlFD, filterMsg); err != nil {
		return fmt.Errorf("add clsact bpf filter: %w", err)
	}
	return nil
}

func detachClsact(ifindex int) error {
	nlFD, err := openNetlinkRouteSocket()
	if err != nil {
		return err
	}
	defer unix.Close(nlFD)

	msg := buildTCNetlinkMsg(
		unix.RTM_DELQDISC,
		unix.NLM_F_REQUEST|unix.NLM_F_ACK,
		1,
		ifindex,
		tcHClsactHandle,
		tcHClsact,
		0,
		encodeNLAttrString(tcaKind, "clsact"),
	)
	if err := sendNetlinkAndWaitAck(nlFD, msg); err != nil &&
		!errors.Is(err, unix.ENOENT) &&
		!errors.Is(err, unix.ENODEV) &&
		!errors.Is(err, unix.EINVAL) {
		return fmt.Errorf("delete clsact qdisc: %w", err)
	}
	return nil
}

func openNetlinkRouteSocket() (int, error) {
	fd, err := unix.Socket(unix.AF_NETLINK, unix.SOCK_RAW|unix.SOCK_CLOEXEC, unix.NETLINK_ROUTE)
	if err != nil {
		return -1, fmt.Errorf("open netlink route socket: %w", err)
	}
	if err := unix.Bind(fd, &unix.SockaddrNetlink{Family: unix.AF_NETLINK}); err != nil {
		_ = unix.Close(fd)
		return -1, fmt.Errorf("bind netlink route socket: %w", err)
	}
	return fd, nil
}

func buildTCNetlinkMsg(msgType, flags uint16, seq uint32, ifindex int, handle, parent, info uint32, attrs []byte) []byte {
	const (
		nlHdrLen = 16
		tcMsgLen = 20
	)
	totalLen := nlHdrLen + tcMsgLen + len(attrs)
	buf := make([]byte, totalLen)
	bo := bpf.HostByteOrder()

	bo.PutUint32(buf[0:4], uint32(totalLen))
	bo.PutUint16(buf[4:6], msgType)
	bo.PutUint16(buf[6:8], flags)
	bo.PutUint32(buf[8:12], seq)
	bo.PutUint32(buf[12:16], 0)

	buf[16] = unix.AF_UNSPEC
	bo.PutUint32(buf[20:24], uint32(int32(ifindex)))
	bo.PutUint32(buf[24:28], handle)
	bo.PutUint32(buf[28:32], parent)
	bo.PutUint32(buf[32:36], info)

	copy(buf[36:], attrs)
	return buf
}

func encodeNLAttr(attrType uint16, payload []byte) []byte {
	rawLen := 4 + len(payload)
	paddedLen := (rawLen + 3) &^ 3
	buf := make([]byte, paddedLen)
	bo := bpf.HostByteOrder()
	bo.PutUint16(buf[0:2], uint16(rawLen))
	bo.PutUint16(buf[2:4], attrType)
	copy(buf[4:], payload)
	return buf
}

func encodeNLAttrString(attrType uint16, s string) []byte {
	payload := append([]byte(s), 0)
	return encodeNLAttr(attrType, payload)
}

func encodeNLAttrU32(attrType uint16, v uint32) []byte {
	var b [4]byte
	bpf.HostByteOrder().PutUint32(b[:], v)
	return encodeNLAttr(attrType, b[:])
}

func sendNetlinkAndWaitAck(fd int, msg []byte) error {
	return sendNetlinkAndWaitAckOps(
		fd,
		msg,
		func(fd int, p []byte) error {
			return unix.Sendto(fd, p, 0, &unix.SockaddrNetlink{Family: unix.AF_NETLINK})
		},
		func(fd int, p []byte) (int, error) {
			n, _, err := unix.Recvfrom(fd, p, 0)
			return n, err
		},
	)
}

func sendNetlinkAndWaitAckOps(
	fd int,
	msg []byte,
	sendFn func(int, []byte) error,
	recvFn func(int, []byte) (int, error),
) error {
	for {
		err := sendFn(fd, msg)
		if errors.Is(err, unix.EINTR) {
			continue
		}
		if err != nil {
			return err
		}
		break
	}
	var resp [4096]byte
	var n int
	for {
		var err error
		n, err = recvFn(fd, resp[:])
		if errors.Is(err, unix.EINTR) {
			continue
		}
		if err != nil {
			return err
		}
		break
	}
	if n < 20 {
		return fmt.Errorf("short netlink response (%d bytes)", n)
	}
	bo := bpf.HostByteOrder()
	msgType := bo.Uint16(resp[4:6])
	if msgType != unix.NLMSG_ERROR {
		return fmt.Errorf("unexpected netlink response type %d", msgType)
	}
	errCode := int32(bo.Uint32(resp[16:20]))
	if errCode == 0 {
		return nil
	}
	if errCode < 0 {
		return unix.Errno(-errCode)
	}
	return unix.Errno(errCode)
}
