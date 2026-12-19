package egress

import (
	"fmt"
	"net/netip"
	"strings"
)

var extraBlockedPrefixes = []netip.Prefix{
	netip.MustParsePrefix("0.0.0.0/8"),
	netip.MustParsePrefix("100.64.0.0/10"),
	netip.MustParsePrefix("169.254.0.0/16"),
	netip.MustParsePrefix("192.0.0.0/24"),
	netip.MustParsePrefix("198.18.0.0/15"),
	netip.MustParsePrefix("240.0.0.0/4"),
	netip.MustParsePrefix("::/96"),
	netip.MustParsePrefix("::ffff:0:0:0/96"),
	netip.MustParsePrefix("64:ff9b::/96"),
	netip.MustParsePrefix("64:ff9b:1::/48"),
	netip.MustParsePrefix("100::/64"),
	netip.MustParsePrefix("2001::/32"),
	netip.MustParsePrefix("2001:2::/48"),
	netip.MustParsePrefix("2002::/16"),
	netip.MustParsePrefix("fec0::/10"),
}

type CompiledPolicy struct {
	id             PolicyID
	defaultAction  Action
	allowDomains   []string
	denyDomains    []string
	allowCIDRs     []netip.Prefix
	denyCIDRs      []netip.Prefix
	allowedPorts   map[int]struct{}
	denyPrivateIPs bool
}

func ValidatePolicy(p Policy) error {
	_, err := CompilePolicy(p)
	return err
}

func CompilePolicy(p Policy) (*CompiledPolicy, error) {
	defaultAction := p.DefaultAction
	if defaultAction == "" {
		defaultAction = ActionDeny
	}
	if defaultAction != ActionAllow && defaultAction != ActionDeny {
		return nil, fmt.Errorf("%w: invalid default action %q", ErrInvalidInput, defaultAction)
	}

	allowDomains, err := normalizeDomainPatterns(p.AllowDomains)
	if err != nil {
		return nil, err
	}
	denyDomains, err := normalizeDomainPatterns(p.DenyDomains)
	if err != nil {
		return nil, err
	}
	allowCIDRs, err := parseCIDRList(p.AllowCIDRs)
	if err != nil {
		return nil, err
	}
	denyCIDRs, err := parseCIDRList(p.DenyCIDRs)
	if err != nil {
		return nil, err
	}

	var ports map[int]struct{}
	if len(p.AllowedPorts) > 0 {
		ports = make(map[int]struct{}, len(p.AllowedPorts))
		for _, port := range p.AllowedPorts {
			if port < 1 || port > 65535 {
				return nil, fmt.Errorf("%w: invalid port %d", ErrInvalidInput, port)
			}
			ports[port] = struct{}{}
		}
	}

	return &CompiledPolicy{
		id:             p.ID,
		defaultAction:  defaultAction,
		allowDomains:   allowDomains,
		denyDomains:    denyDomains,
		allowCIDRs:     allowCIDRs,
		denyCIDRs:      denyCIDRs,
		allowedPorts:   ports,
		denyPrivateIPs: !p.AllowPrivateIPs,
	}, nil
}

func (c *CompiledPolicy) isPortAllowed(protocol string, port int) bool {
	if len(c.allowedPorts) > 0 {
		_, ok := c.allowedPorts[port]
		return ok
	}
	switch strings.ToLower(protocol) {
	case "http":
		return port == 80
	case "connect":
		return port == 443
	default:
		return port == 80 || port == 443
	}
}

func (c *CompiledPolicy) EvaluateHostPort(host string, port int) (Action, string) {
	return c.EvaluateProtocolHostPort("", host, port)
}

func (c *CompiledPolicy) EvaluateProtocolHostPort(protocol, host string, port int) (Action, string) {
	if port < 1 || port > 65535 {
		return ActionDeny, "invalid_port"
	}
	if !c.isPortAllowed(protocol, port) {
		return ActionDeny, "port_denied"
	}

	norm := NormalizeHost(host)
	if norm == "" {
		return ActionDeny, "invalid_host"
	}
	if addr, err := netip.ParseAddr(norm); err == nil {
		return c.EvaluateIP(addr)
	}
	if matchAnyPattern(c.denyDomains, norm) {
		return ActionDeny, "domain_denied"
	}
	if matchAnyPattern(c.allowDomains, norm) {
		return ActionAllow, "domain_allowed"
	}
	if c.defaultAction == ActionAllow {
		return ActionAllow, "default_allow"
	}
	return ActionDeny, "default_deny"
}

func (c *CompiledPolicy) EvaluateIP(addr netip.Addr) (Action, string) {
	if !addr.IsValid() {
		return ActionDeny, "invalid_ip"
	}
	if addr.Zone() != "" {
		if c.denyPrivateIPs {
			return ActionDeny, "private_ip_denied"
		}
		return ActionDeny, "invalid_ip"
	}
	addr = addr.Unmap()
	if c.denyPrivateIPs && IsPrivateOrSpecialIP(addr) {
		return ActionDeny, "private_ip_denied"
	}
	if matchAnyPrefix(c.denyCIDRs, addr) {
		return ActionDeny, "cidr_denied"
	}
	if matchAnyPrefix(c.allowCIDRs, addr) {
		return ActionAllow, "cidr_allowed"
	}
	if c.defaultAction == ActionAllow {
		return ActionAllow, "default_allow"
	}
	return ActionDeny, "default_deny"
}

func (c *CompiledPolicy) checkStage1(protocol, host string, port int) (hostAllowed bool, reason string, denied bool) {
	if port < 1 || port > 65535 {
		return false, "invalid_port", true
	}
	if !c.isPortAllowed(protocol, port) {
		return false, "port_denied", true
	}
	norm := NormalizeHost(host)
	if norm == "" {
		return false, "invalid_host", true
	}
	if addr, err := netip.ParseAddr(norm); err == nil {
		act, rsn := c.EvaluateIP(addr)
		if act != ActionAllow {
			return false, rsn, true
		}
		return true, rsn, false
	}
	if matchAnyPattern(c.denyDomains, norm) {
		return false, "domain_denied", true
	}
	if matchAnyPattern(c.allowDomains, norm) {
		return true, "domain_allowed", false
	}
	if c.defaultAction == ActionAllow {
		return true, "default_allow", false
	}
	return false, "default_deny", true
}

func (c *CompiledPolicy) evaluateResolvedIP(addr netip.Addr, hostAllowed bool) (Action, string) {
	if !addr.IsValid() {
		return ActionDeny, "invalid_ip"
	}
	if addr.Zone() != "" {
		if c.denyPrivateIPs {
			return ActionDeny, "private_ip_denied"
		}
		return ActionDeny, "invalid_ip"
	}
	addr = addr.Unmap()
	if c.denyPrivateIPs && IsPrivateOrSpecialIP(addr) {
		return ActionDeny, "private_ip_denied"
	}
	if matchAnyPrefix(c.denyCIDRs, addr) {
		return ActionDeny, "cidr_denied"
	}
	if hostAllowed {
		return ActionAllow, "allowed"
	}
	return ActionDeny, "default_deny"
}

func IsPrivateOrSpecialIP(addr netip.Addr) bool {
	if !addr.IsValid() || addr.Zone() != "" {
		return true
	}
	addr = addr.Unmap()
	if addr.IsLoopback() ||
		addr.IsPrivate() ||
		addr.IsLinkLocalUnicast() ||
		addr.IsLinkLocalMulticast() ||
		addr.IsMulticast() ||
		addr.IsUnspecified() {
		return true
	}
	return matchAnyPrefix(extraBlockedPrefixes, addr)
}

func NormalizeHost(host string) string {
	h := strings.TrimSpace(host)
	if strings.HasPrefix(h, "[") && strings.HasSuffix(h, "]") {
		h = h[1 : len(h)-1]
	}
	h = strings.TrimSuffix(strings.ToLower(h), ".")
	return h
}

func MatchHostPattern(pattern, host string) bool {
	p := normalizePattern(pattern)
	h := NormalizeHost(host)
	if p == "" || h == "" {
		return false
	}
	if p == "*" {
		return true
	}
	if strings.HasPrefix(p, "*.") {
		suffix := p[1:]
		return len(h) > len(suffix) && strings.HasSuffix(h, suffix)
	}
	return h == p
}

func normalizePattern(raw string) string {
	return strings.TrimSuffix(strings.ToLower(strings.TrimSpace(raw)), ".")
}

func validateDomainPattern(p string) error {
	if p == "" {
		return fmt.Errorf("%w: domain pattern must not be empty", ErrInvalidInput)
	}
	if strings.ContainsAny(p, " \t\r\n/:") {
		return fmt.Errorf("%w: invalid domain pattern %q", ErrInvalidInput, p)
	}
	if p == "*" {
		return nil
	}
	if strings.HasPrefix(p, "*.") {
		rest := p[2:]
		if rest == "" || strings.Contains(rest, "*") {
			return fmt.Errorf("%w: invalid wildcard domain pattern %q", ErrInvalidInput, p)
		}
		return nil
	}
	if strings.Contains(p, "*") {
		return fmt.Errorf("%w: invalid domain pattern %q", ErrInvalidInput, p)
	}
	return nil
}

func normalizeDomainPatterns(patterns []string) ([]string, error) {
	if len(patterns) == 0 {
		return nil, nil
	}
	out := make([]string, 0, len(patterns))
	for _, raw := range patterns {
		p := normalizePattern(raw)
		if err := validateDomainPattern(p); err != nil {
			return nil, err
		}
		out = append(out, p)
	}
	return out, nil
}

func parseCIDRList(rawList []string) ([]netip.Prefix, error) {
	if len(rawList) == 0 {
		return nil, nil
	}
	out := make([]netip.Prefix, 0, len(rawList))
	for _, raw := range rawList {
		s := strings.TrimSpace(raw)
		if s == "" {
			return nil, fmt.Errorf("%w: CIDR must not be empty", ErrInvalidInput)
		}
		if strings.Contains(s, "/") {
			pfx, err := netip.ParsePrefix(s)
			if err != nil {
				return nil, fmt.Errorf("%w: invalid CIDR %q: %w", ErrInvalidInput, s, err)
			}
			out = append(out, pfx.Masked())
			continue
		}
		addr, err := netip.ParseAddr(s)
		if err != nil || addr.Zone() != "" {
			return nil, fmt.Errorf("%w: invalid IP/CIDR %q", ErrInvalidInput, s)
		}
		addr = addr.Unmap()
		out = append(out, netip.PrefixFrom(addr, addr.BitLen()))
	}
	return out, nil
}

func matchAnyPattern(patterns []string, host string) bool {
	for _, p := range patterns {
		if MatchHostPattern(p, host) {
			return true
		}
	}
	return false
}

func matchAnyPrefix(prefixes []netip.Prefix, addr netip.Addr) bool {
	for _, pfx := range prefixes {
		if pfx.Contains(addr) {
			return true
		}
	}
	return false
}
