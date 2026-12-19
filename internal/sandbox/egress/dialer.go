package egress

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"strconv"
	"syscall"
	"time"
)

const defaultDialTimeout = 15 * time.Second

type HostResolver interface {
	LookupNetIP(ctx context.Context, network, host string) ([]netip.Addr, error)
}

type SafeDialer struct {
	policy   *CompiledPolicy
	resolver HostResolver
	dialer   *net.Dialer
}

func NewSafeDialer(policy *CompiledPolicy, resolver HostResolver, timeout time.Duration) *SafeDialer {
	if resolver == nil {
		resolver = net.DefaultResolver
	}
	if timeout <= 0 {
		timeout = defaultDialTimeout
	}
	return &SafeDialer{
		policy:   policy,
		resolver: resolver,
		dialer: &net.Dialer{
			Timeout:   timeout,
			KeepAlive: 30 * time.Second,
			Control: func(_, address string, _ syscall.RawConn) error {
				if policy == nil {
					return ErrPolicyDenied
				}
				ap, err := netip.ParseAddrPort(address)
				if err != nil {
					return fmt.Errorf("%w: invalid dial address %q", ErrPolicyDenied, address)
				}
				act, reason := policy.evaluateResolvedIP(ap.Addr(), true)
				if act != ActionAllow {
					return wrapPolicyReasonError(reason)
				}
				return nil
			},
		},
	}
}

func (d *SafeDialer) DialHostPort(ctx context.Context, network, host string, port int) (net.Conn, netip.Addr, string, error) {
	return d.DialProtocolHostPort(ctx, "", network, host, port)
}

func (d *SafeDialer) DialProtocolHostPort(ctx context.Context, protocol, network, host string, port int) (net.Conn, netip.Addr, string, error) {
	if ctx == nil {
		return nil, netip.Addr{}, "nil_context", ErrNilContext
	}
	if d.policy == nil {
		return nil, netip.Addr{}, "no_policy", ErrPolicyDenied
	}

	hostAllowed, stage1Reason, denied := d.policy.checkStage1(protocol, host, port)
	if denied {
		return nil, netip.Addr{}, stage1Reason, wrapPolicyReasonError(stage1Reason)
	}

	norm := NormalizeHost(host)
	var candidates []netip.Addr
	if addr, err := netip.ParseAddr(norm); err == nil {
		candidates = []netip.Addr{addr.Unmap()}
	} else {
		ips, err := d.resolver.LookupNetIP(ctx, "ip", norm)
		if err != nil {
			return nil, netip.Addr{}, "dns_error", fmt.Errorf("egress: resolve %s: %w", norm, err)
		}
		if len(ips) == 0 {
			return nil, netip.Addr{}, "dns_empty", fmt.Errorf("egress: resolve %s: no addresses", norm)
		}
		candidates = make([]netip.Addr, 0, len(ips))
		for _, ip := range ips {
			candidates = append(candidates, ip.Unmap())
		}
	}

	allowedIPs := make([]netip.Addr, 0, len(candidates))
	firstDenyReason := ""
	for _, ip := range candidates {
		act, rsn := d.policy.evaluateResolvedIP(ip, hostAllowed)
		if act != ActionAllow {
			if firstDenyReason == "" {
				firstDenyReason = rsn
			}
			continue
		}
		allowedIPs = append(allowedIPs, ip)
	}

	if len(allowedIPs) == 0 {
		if firstDenyReason == "" {
			firstDenyReason = "default_deny"
		}
		return nil, candidates[0], firstDenyReason, wrapPolicyReasonError(firstDenyReason)
	}

	if network == "" {
		network = "tcp"
	}
	portStr := strconv.Itoa(port)
	var lastErr error
	for _, ip := range allowedIPs {
		target := net.JoinHostPort(ip.String(), portStr)
		conn, err := d.dialer.DialContext(ctx, network, target)
		if err == nil {
			return conn, ip, stage1Reason, nil
		}
		lastErr = err
	}
	return nil, allowedIPs[0], "dial_error", lastErr
}

func wrapPolicyReasonError(reason string) error {
	if reason == "private_ip_denied" {
		return fmt.Errorf("%w: %w", ErrPolicyDenied, ErrPrivateIPBlocked)
	}
	return fmt.Errorf("%w: %s", ErrPolicyDenied, reason)
}

func isPolicyDenyError(err error) bool {
	return errors.Is(err, ErrPolicyDenied) || errors.Is(err, ErrPrivateIPBlocked)
}
