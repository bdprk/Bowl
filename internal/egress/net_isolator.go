package egress

import (
	"context"
	"encoding/binary"
	"fmt"
	"net/netip"
	"sync"
)

const (
	DefaultTAPBaseCIDR   = "10.200.0.0/16"
	DefaultTAPNamePrefix = "btap"
)

type NetworkAllocation struct {
	SandboxID  string
	DeviceName string
	HostIP     string
	GuestIP    string
	SubnetCIDR string
	PrefixLen  int
	GuestMAC   string
}

type NetIsolator interface {
	Setup(ctx context.Context, sandboxID string) (NetworkAllocation, error)
	Activate(ctx context.Context, sandboxID string, proxyPort uint16) error
	Teardown(ctx context.Context, sandboxID string) error
	Close() error
}

type TAPIsolatorOptions struct {
	BaseCIDR   string
	NamePrefix string
	OwnerUID   int
	OwnerGID   int
}

type SubnetAllocator struct {
	mu       sync.Mutex
	baseIP   uint32
	maxSlots int
	used     map[int]string
	byID     map[string]int
}

func NewSubnetAllocator(baseCIDR string) (*SubnetAllocator, error) {
	if baseCIDR == "" {
		baseCIDR = DefaultTAPBaseCIDR
	}
	pfx, err := netip.ParsePrefix(baseCIDR)
	if err != nil {
		return nil, fmt.Errorf("%w: invalid base CIDR %q: %w", ErrInvalidInput, baseCIDR, err)
	}
	addr := pfx.Masked().Addr().Unmap()
	if !addr.Is4() {
		return nil, fmt.Errorf("%w: TAP base CIDR must be IPv4: %q", ErrInvalidInput, baseCIDR)
	}
	bits := pfx.Bits()
	if bits > 30 || bits < 8 {
		return nil, fmt.Errorf("%w: TAP base CIDR prefix length must be between /8 and /30: %q", ErrInvalidInput, baseCIDR)
	}
	b := addr.As4()
	base := binary.BigEndian.Uint32(b[:])
	maxSlots := 1 << (30 - bits)
	return &SubnetAllocator{
		baseIP:   base,
		maxSlots: maxSlots,
		used:     make(map[int]string),
		byID:     make(map[string]int),
	}, nil
}

func (a *SubnetAllocator) Allocate(sandboxID string) (int, NetworkAllocation, error) {
	if sandboxID == "" {
		return 0, NetworkAllocation{}, fmt.Errorf("%w: sandbox id must not be empty", ErrInvalidInput)
	}
	a.mu.Lock()
	defer a.mu.Unlock()

	if _, exists := a.byID[sandboxID]; exists {
		return 0, NetworkAllocation{}, fmt.Errorf("%w: %s", ErrAlreadyAttached, sandboxID)
	}
	slot := -1
	for i := 0; i < a.maxSlots; i++ {
		if _, taken := a.used[i]; !taken {
			slot = i
			break
		}
	}
	if slot < 0 {
		return 0, NetworkAllocation{}, fmt.Errorf("%w: no free /30 subnets available", ErrInvalidInput)
	}
	a.used[slot] = sandboxID
	a.byID[sandboxID] = slot

	netIP := a.baseIP + uint32(slot*4)
	hostIP := uint32ToIPv4(netIP + 1)
	guestIP := uint32ToIPv4(netIP + 2)
	networkAddr := uint32ToIPv4(netIP)
	mac := fmt.Sprintf("02:42:0a:%02x:%02x:%02x", (slot>>16)&0xff, (slot>>8)&0xff, slot&0xff)

	return slot, NetworkAllocation{
		SandboxID:  sandboxID,
		HostIP:     hostIP.String(),
		GuestIP:    guestIP.String(),
		SubnetCIDR: fmt.Sprintf("%s/30", networkAddr.String()),
		PrefixLen:  30,
		GuestMAC:   mac,
	}, nil
}

func (a *SubnetAllocator) Release(sandboxID string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	slot, ok := a.byID[sandboxID]
	if !ok {
		return
	}
	delete(a.byID, sandboxID)
	delete(a.used, slot)
}

func uint32ToIPv4(v uint32) netip.Addr {
	var b [4]byte
	binary.BigEndian.PutUint32(b[:], v)
	return netip.AddrFrom4(b)
}

type LoopbackIsolator struct {
	mu     sync.Mutex
	active map[string]NetworkAllocation
}

func NewLoopbackIsolator() *LoopbackIsolator {
	return &LoopbackIsolator{
		active: make(map[string]NetworkAllocation),
	}
}

func (l *LoopbackIsolator) Setup(ctx context.Context, sandboxID string) (NetworkAllocation, error) {
	if ctx == nil {
		return NetworkAllocation{}, ErrNilContext
	}
	if sandboxID == "" {
		return NetworkAllocation{}, fmt.Errorf("%w: sandbox id must not be empty", ErrInvalidInput)
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if _, exists := l.active[sandboxID]; exists {
		return NetworkAllocation{}, fmt.Errorf("%w: %s", ErrAlreadyAttached, sandboxID)
	}
	alloc := NetworkAllocation{
		SandboxID:  sandboxID,
		HostIP:     "127.0.0.1",
		GuestIP:    "127.0.0.1",
		SubnetCIDR: "127.0.0.1/32",
		PrefixLen:  32,
	}
	l.active[sandboxID] = alloc
	return alloc, nil
}

func (l *LoopbackIsolator) Activate(ctx context.Context, sandboxID string, proxyPort uint16) error {
	if ctx == nil {
		return ErrNilContext
	}
	if sandboxID == "" {
		return fmt.Errorf("%w: sandbox id must not be empty", ErrInvalidInput)
	}
	if proxyPort == 0 {
		return fmt.Errorf("%w: proxy port must not be zero", ErrInvalidInput)
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if _, exists := l.active[sandboxID]; !exists {
		return fmt.Errorf("%w: %s", ErrNotAttached, sandboxID)
	}
	return nil
}

func (l *LoopbackIsolator) Teardown(ctx context.Context, sandboxID string) error {
	if ctx == nil {
		return ErrNilContext
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	delete(l.active, sandboxID)
	return nil
}

func (l *LoopbackIsolator) Close() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	clear(l.active)
	return nil
}
