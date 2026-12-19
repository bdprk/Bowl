package ingress

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net"
	"regexp"
	"strconv"
	"strings"
	"sync"

	"github.com/starsrc/bowl/internal/sandbox/agentproto"
)

const (
	ReservedControlPort uint16 = uint16(agentproto.DefaultPort)

	DefaultMaxConns = 64

	MinAuthSecretBytes = 32

	maxDNSLabelLen = 63
)

var (
	ErrInvalidInput  = errors.New("ingress: invalid input")
	ErrForbiddenPort = errors.New("ingress: port 5200 is reserved")
	ErrInvalidHost   = errors.New("ingress: invalid host")
	ErrNotFound      = errors.New("ingress: route not found")
	ErrUnauthorized  = errors.New("ingress: unauthorized")
)

var (
	validSandboxIDRe = regexp.MustCompile(`^([a-z0-9][a-z0-9-]*[a-z0-9]|[a-z0-9])$`)
	validDNSLabelRe  = regexp.MustCompile(`^([a-z0-9][a-z0-9-]*[a-z0-9]|[a-z0-9])$`)
)

type GuestDialer interface {
	DialIngress(ctx context.Context, sandboxID string, guestPort uint16) (net.Conn, error)
}

type GuestDialerFunc func(ctx context.Context, sandboxID string, guestPort uint16) (net.Conn, error)

func (f GuestDialerFunc) DialIngress(ctx context.Context, sandboxID string, guestPort uint16) (net.Conn, error) {
	return f(ctx, sandboxID, guestPort)
}

type Route struct {
	SandboxID      string
	ExposedPorts   map[uint16]struct{}
	Public         bool
	AuthSecret     []byte
	MaxConns       int
	MaxBytesPerSec int64
}

type RouteStore interface {
	Register(route Route) error
	Unregister(sandboxID string)
	Lookup(sandboxID string) (Route, bool)
}

type unregisterHooker interface {
	addEvictHook(fn func(sandboxID string))
}

type MemoryRouteStore struct {
	mu     sync.RWMutex
	routes map[string]Route
	hooks  []func(sandboxID string)
}

func NewMemoryRouteStore() *MemoryRouteStore {
	return &MemoryRouteStore{
		routes: make(map[string]Route),
	}
}

func (s *MemoryRouteStore) addEvictHook(fn func(sandboxID string)) {
	if fn == nil {
		return
	}
	s.mu.Lock()
	s.hooks = append(s.hooks, fn)
	s.mu.Unlock()
}

func (s *MemoryRouteStore) Register(route Route) error {
	normalized, err := validateAndCloneRoute(route)
	if err != nil {
		return err
	}

	s.mu.Lock()
	_, existed := s.routes[normalized.SandboxID]
	s.routes[normalized.SandboxID] = normalized
	var hooks []func(string)
	if existed && len(s.hooks) > 0 {
		hooks = append(hooks, s.hooks...)
	}
	s.mu.Unlock()

	for _, fn := range hooks {
		fn(normalized.SandboxID)
	}
	return nil
}

func (s *MemoryRouteStore) Unregister(sandboxID string) {
	s.mu.Lock()
	delete(s.routes, sandboxID)
	var hooks []func(string)
	if len(s.hooks) > 0 {
		hooks = append(hooks, s.hooks...)
	}
	s.mu.Unlock()

	for _, fn := range hooks {
		fn(sandboxID)
	}
}

func (s *MemoryRouteStore) Lookup(sandboxID string) (Route, bool) {
	s.mu.RLock()
	r, ok := s.routes[sandboxID]
	s.mu.RUnlock()
	if !ok {
		return Route{}, false
	}
	return cloneRoute(r), true
}

func ValidateRoute(r Route) error {
	_, err := validateAndCloneRoute(r)
	return err
}

func validateAndCloneRoute(r Route) (Route, error) {
	if !isValidSandboxID(r.SandboxID) {
		return Route{}, fmt.Errorf("%w: invalid sandbox id %q", ErrInvalidInput, r.SandboxID)
	}
	for port := range r.ExposedPorts {
		if port == 0 {
			return Route{}, fmt.Errorf("%w: exposed port must not be 0", ErrInvalidInput)
		}
		if port == ReservedControlPort {
			return Route{}, ErrForbiddenPort
		}
	}
	if !r.Public && len(r.AuthSecret) < MinAuthSecretBytes {
		return Route{}, fmt.Errorf("%w: private route requires auth secret >= %d bytes", ErrInvalidInput, MinAuthSecretBytes)
	}
	if r.MaxConns < 0 {
		return Route{}, fmt.Errorf("%w: max_conns must be >= 0", ErrInvalidInput)
	}
	if r.MaxBytesPerSec < 0 {
		return Route{}, fmt.Errorf("%w: max_bytes_per_sec must be >= 0", ErrInvalidInput)
	}

	cloned := cloneRoute(r)
	if cloned.MaxConns == 0 {
		cloned.MaxConns = DefaultMaxConns
	}
	return cloned, nil
}

func cloneRoute(r Route) Route {
	out := r
	if r.ExposedPorts != nil {
		out.ExposedPorts = maps.Clone(r.ExposedPorts)
	}
	if len(r.AuthSecret) > 0 {
		out.AuthSecret = append([]byte(nil), r.AuthSecret...)
	}
	return out
}

func isValidSandboxID(id string) bool {
	if len(id) == 0 || len(id) > maxDNSLabelLen {
		return false
	}
	return validSandboxIDRe.MatchString(id)
}

type ParsedTarget struct {
	Port           uint16
	SandboxID      string
	NormalizedHost string
}

type SubdomainParser struct {
	domain string
	re     *regexp.Regexp
}

func NewSubdomainParser(sandboxDomain string) (*SubdomainParser, error) {
	domain, err := normalizeSandboxDomain(sandboxDomain)
	if err != nil {
		return nil, err
	}
	pattern := `^([1-9][0-9]{0,4})-([a-z0-9][a-z0-9-]*[a-z0-9]|[a-z0-9])\.` + regexp.QuoteMeta(domain) + `$`
	re, err := regexp.Compile(pattern)
	if err != nil {
		return nil, fmt.Errorf("%w: compile subdomain regex: %v", ErrInvalidInput, err)
	}
	return &SubdomainParser{
		domain: domain,
		re:     re,
	}, nil
}

func (p *SubdomainParser) Parse(rawHost string) (ParsedTarget, error) {
	norm := NormalizeHost(rawHost)
	if norm == "" {
		return ParsedTarget{}, ErrInvalidHost
	}
	m := p.re.FindStringSubmatch(norm)
	if len(m) != 3 {
		return ParsedTarget{}, ErrInvalidHost
	}

	if len(m[1])+1+len(m[2]) > maxDNSLabelLen {
		return ParsedTarget{}, ErrInvalidHost
	}
	portNum, err := strconv.ParseUint(m[1], 10, 16)
	if err != nil || portNum == 0 {
		return ParsedTarget{}, ErrInvalidHost
	}
	port := uint16(portNum)
	if port == ReservedControlPort {
		return ParsedTarget{}, ErrForbiddenPort
	}
	return ParsedTarget{
		Port:           port,
		SandboxID:      m[2],
		NormalizedHost: norm,
	}, nil
}

func NormalizeHost(raw string) string {
	h := strings.TrimSpace(raw)
	if h == "" {
		return ""
	}
	if strings.ContainsAny(h, " \t\r\n/\\@?#") {
		return ""
	}
	if host, port, err := net.SplitHostPort(h); err == nil {
		if port == "" {
			return ""
		}
		for i := 0; i < len(port); i++ {
			if port[i] < '0' || port[i] > '9' {
				return ""
			}
		}
		h = host
	} else if strings.Contains(h, ":") {
		if strings.HasPrefix(h, "[") && strings.HasSuffix(h, "]") {
			h = h[1 : len(h)-1]
		} else {
			return ""
		}
	}
	h = strings.ToLower(h)
	h = strings.TrimSuffix(h, ".")
	if h == "" || strings.HasPrefix(h, ".") || strings.Contains(h, "..") {
		return ""
	}
	return h
}

func normalizeSandboxDomain(raw string) (string, error) {
	d := strings.TrimSpace(raw)
	if d == "" || strings.ContainsAny(d, " \t\r\n/\\:@?*") {
		return "", fmt.Errorf("%w: invalid sandbox domain %q", ErrInvalidInput, raw)
	}
	d = strings.ToLower(strings.TrimSuffix(d, "."))
	if d == "" || strings.HasPrefix(d, ".") || strings.Contains(d, "..") {
		return "", fmt.Errorf("%w: invalid sandbox domain %q", ErrInvalidInput, raw)
	}
	labels := strings.Split(d, ".")
	for _, lbl := range labels {
		if len(lbl) == 0 || len(lbl) > maxDNSLabelLen || !validDNSLabelRe.MatchString(lbl) {
			return "", fmt.Errorf("%w: invalid sandbox domain label %q", ErrInvalidInput, lbl)
		}
	}
	return d, nil
}
