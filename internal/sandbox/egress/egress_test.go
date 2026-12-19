package egress_test

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/starsrc/bowl/internal/objectstore/pgtest"
	"github.com/starsrc/bowl/internal/sandbox/egress"
)

type staticResolver struct {
	mu      sync.Mutex
	records map[string][]netip.Addr
	calls   map[string]int
}

func newStaticResolver(records map[string][]string) *staticResolver {
	parsed := make(map[string][]netip.Addr, len(records))
	for host, ips := range records {
		list := make([]netip.Addr, 0, len(ips))
		for _, ip := range ips {
			list = append(list, netip.MustParseAddr(ip))
		}
		parsed[egress.NormalizeHost(host)] = list
	}
	return &staticResolver{
		records: parsed,
		calls:   make(map[string]int),
	}
}

func (r *staticResolver) LookupNetIP(_ context.Context, _, host string) ([]netip.Addr, error) {
	norm := egress.NormalizeHost(host)
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls[norm]++
	ips, ok := r.records[norm]
	if !ok {
		return nil, &net.DNSError{Err: "no such host", Name: host, IsNotFound: true}
	}
	out := make([]netip.Addr, len(ips))
	copy(out, ips)
	return out, nil
}

func (r *staticResolver) CallCount(host string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.calls[egress.NormalizeHost(host)]
}

func randomMasterKey(t *testing.T) []byte {
	t.Helper()
	key := make([]byte, egress.MasterKeySize)
	if _, err := io.ReadFull(rand.Reader, key); err != nil {
		t.Fatalf("generate master key: %v", err)
	}
	return key
}

type recordingIsolator struct {
	inner       *egress.LoopbackIsolator
	mu          sync.Mutex
	calls       []string
	activated   map[string]uint16
	activateErr error
}

func newRecordingIsolator(activateErr error) *recordingIsolator {
	return &recordingIsolator{
		inner:       egress.NewLoopbackIsolator(),
		activated:   make(map[string]uint16),
		activateErr: activateErr,
	}
}

func (r *recordingIsolator) Setup(ctx context.Context, sandboxID string) (egress.NetworkAllocation, error) {
	alloc, err := r.inner.Setup(ctx, sandboxID)
	if err == nil {
		r.mu.Lock()
		r.calls = append(r.calls, "setup:"+sandboxID)
		r.mu.Unlock()
	}
	return alloc, err
}

func (r *recordingIsolator) Activate(ctx context.Context, sandboxID string, proxyPort uint16) error {
	r.mu.Lock()
	r.calls = append(r.calls, "activate:"+sandboxID)
	r.activated[sandboxID] = proxyPort
	err := r.activateErr
	r.mu.Unlock()
	if err != nil {
		return err
	}
	return r.inner.Activate(ctx, sandboxID, proxyPort)
}

func (r *recordingIsolator) Teardown(ctx context.Context, sandboxID string) error {
	r.mu.Lock()
	r.calls = append(r.calls, "teardown:"+sandboxID)
	r.mu.Unlock()
	return r.inner.Teardown(ctx, sandboxID)
}

func (r *recordingIsolator) Close() error {
	return r.inner.Close()
}

func TestPolicyEvaluation(t *testing.T) {
	compiled, err := egress.CompilePolicy(egress.Policy{
		DefaultAction: egress.ActionDeny,
		AllowDomains:  []string{"api.example.com", "*.github.com"},
		DenyDomains:   []string{"evil.github.com", "api.example.com"},
		AllowCIDRs:    []string{"203.0.113.0/24"},
		DenyCIDRs:     []string{"203.0.113.50/32"},
		AllowedPorts:  []int{80, 443},
	})
	if err != nil {
		t.Fatalf("CompilePolicy: %v", err)
	}

	cases := []struct {
		name   string
		host   string
		port   int
		want   egress.Action
		reason string
	}{
		{name: "deny overrides allow exact", host: "api.example.com", port: 443, want: egress.ActionDeny, reason: "domain_denied"},
		{name: "wildcard allow", host: "raw.github.com", port: 443, want: egress.ActionAllow, reason: "domain_allowed"},
		{name: "nested wildcard allow", host: "a.b.github.com.", port: 80, want: egress.ActionAllow, reason: "domain_allowed"},
		{name: "wildcard does not match apex", host: "github.com", port: 443, want: egress.ActionDeny, reason: "default_deny"},
		{name: "wildcard does not match suffix", host: "notgithub.com", port: 443, want: egress.ActionDeny, reason: "default_deny"},
		{name: "deny overrides wildcard allow", host: "EVIL.GITHUB.COM", port: 443, want: egress.ActionDeny, reason: "domain_denied"},
		{name: "port denied", host: "raw.github.com", port: 8080, want: egress.ActionDeny, reason: "port_denied"},
		{name: "cidr allow", host: "203.0.113.10", port: 443, want: egress.ActionAllow, reason: "cidr_allowed"},
		{name: "cidr deny overrides allow", host: "203.0.113.50", port: 443, want: egress.ActionDeny, reason: "cidr_denied"},
		{name: "ssrf loopback ipv4", host: "127.0.0.1", port: 80, want: egress.ActionDeny, reason: "private_ip_denied"},
		{name: "ssrf rfc1918", host: "10.0.0.1", port: 443, want: egress.ActionDeny, reason: "private_ip_denied"},
		{name: "ssrf imds link local", host: "169.254.169.254", port: 80, want: egress.ActionDeny, reason: "private_ip_denied"},
		{name: "ssrf ipv6 loopback", host: "[::1]", port: 443, want: egress.ActionDeny, reason: "private_ip_denied"},
		{name: "ssrf ipv4-mapped ipv6", host: "::ffff:169.254.169.254", port: 80, want: egress.ActionDeny, reason: "private_ip_denied"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, reason := compiled.EvaluateHostPort(tc.host, tc.port)
			if got != tc.want || reason != tc.reason {
				t.Fatalf("EvaluateHostPort(%q, %d) = (%s, %s), want (%s, %s)", tc.host, tc.port, got, reason, tc.want, tc.reason)
			}
		})
	}
}

func TestAllowPrivateIPsFailClosedDefault(t *testing.T) {

	compiled, err := egress.CompilePolicy(egress.Policy{
		DefaultAction: egress.ActionAllow,
	})
	if err != nil {
		t.Fatalf("CompilePolicy: %v", err)
	}

	blocked := []string{
		"127.0.0.1",
		"10.0.0.1",
		"169.254.169.254",
		"192.0.0.1",
		"198.18.0.1",
		"::1",
		"::ffff:169.254.169.254",
		"::127.0.0.1",
		"::ffff:0:127.0.0.1",
		"64:ff9b::169.254.169.254",
		"64:ff9b:1::127.0.0.1",
		"2002:7f00:1::",
		"2001:0:4136:e378::1",
		"2001:2::1",
		"fec0::1",
		"fe80::1%eth0",
	}

	for _, host := range blocked {
		act, reason := compiled.EvaluateHostPort(host, 443)
		if act != egress.ActionDeny || reason != "private_ip_denied" {
			t.Errorf("EvaluateHostPort(%q, 443) = (%s, %s), want (deny, private_ip_denied)", host, act, reason)
		}
		if addr, err := netip.ParseAddr(host); err == nil {
			if !egress.IsPrivateOrSpecialIP(addr) {
				t.Errorf("IsPrivateOrSpecialIP(%q) = false, want true", host)
			}
		}
	}

	def, err := egress.CompilePolicy(egress.DefaultPolicy())
	if err != nil {
		t.Fatalf("CompilePolicy(DefaultPolicy): %v", err)
	}
	if act, reason := def.EvaluateHostPort("127.0.0.1", 443); act != egress.ActionDeny || reason != "private_ip_denied" {
		t.Fatalf("DefaultPolicy 127.0.0.1 = (%s, %s), want (deny, private_ip_denied)", act, reason)
	}
	if act, reason := def.EvaluateHostPort("example.com", 443); act != egress.ActionDeny || reason != "default_deny" {
		t.Fatalf("DefaultPolicy example.com = (%s, %s), want (deny, default_deny)", act, reason)
	}
}

func TestAllowCIDRsNoDNSExfiltration(t *testing.T) {
	resolver := newStaticResolver(map[string][]string{
		"exfil.attacker.example": {"203.0.113.10"},
	})
	compiled, err := egress.CompilePolicy(egress.Policy{
		DefaultAction: egress.ActionDeny,
		AllowCIDRs:    []string{"203.0.113.0/24"},
		AllowedPorts:  []int{80, 443},
	})
	if err != nil {
		t.Fatalf("CompilePolicy: %v", err)
	}

	dialer := egress.NewSafeDialer(compiled, resolver, 0)
	_, _, reason, err := dialer.DialHostPort(context.Background(), "tcp", "exfil.attacker.example", 443)
	if !errors.Is(err, egress.ErrPolicyDenied) || reason != "default_deny" {
		t.Fatalf("DialHostPort = (%s, %v), want (default_deny, ErrPolicyDenied)", reason, err)
	}
	if calls := resolver.CallCount("exfil.attacker.example"); calls != 0 {
		t.Fatalf("DNS exfiltration detected: resolver called %d times, want 0", calls)
	}

	if act, rsn := compiled.EvaluateHostPort("203.0.113.10", 443); act != egress.ActionAllow || rsn != "cidr_allowed" {
		t.Fatalf("EvaluateHostPort(203.0.113.10, 443) = (%s, %s), want (allow, cidr_allowed)", act, rsn)
	}
}

func TestDefaultAllowedPorts(t *testing.T) {
	compiled, err := egress.CompilePolicy(egress.Policy{
		DefaultAction: egress.ActionAllow,
	})
	if err != nil {
		t.Fatalf("CompilePolicy: %v", err)
	}

	cases := []struct {
		proto  string
		port   int
		want   egress.Action
		reason string
	}{
		{proto: "http", port: 80, want: egress.ActionAllow, reason: "default_allow"},
		{proto: "http", port: 443, want: egress.ActionDeny, reason: "port_denied"},
		{proto: "http", port: 8080, want: egress.ActionDeny, reason: "port_denied"},
		{proto: "connect", port: 443, want: egress.ActionAllow, reason: "default_allow"},
		{proto: "connect", port: 80, want: egress.ActionDeny, reason: "port_denied"},
		{proto: "connect", port: 22, want: egress.ActionDeny, reason: "port_denied"},
	}
	for _, tc := range cases {
		got, reason := compiled.EvaluateProtocolHostPort(tc.proto, "example.com", tc.port)
		if got != tc.want || reason != tc.reason {
			t.Errorf("EvaluateProtocolHostPort(%q, example.com, %d) = (%s, %s), want (%s, %s)",
				tc.proto, tc.port, got, reason, tc.want, tc.reason)
		}
	}

	explicit, err := egress.CompilePolicy(egress.Policy{
		DefaultAction: egress.ActionAllow,
		AllowedPorts:  []int{8443},
	})
	if err != nil {
		t.Fatalf("CompilePolicy explicit: %v", err)
	}
	if act, _ := explicit.EvaluateProtocolHostPort("connect", "example.com", 8443); act != egress.ActionAllow {
		t.Fatalf("explicit port 8443 should be allowed")
	}
	if act, rsn := explicit.EvaluateProtocolHostPort("connect", "example.com", 443); act != egress.ActionDeny || rsn != "port_denied" {
		t.Fatalf("explicit port list should deny 443: (%s, %s)", act, rsn)
	}
}

func TestSafeDialerSSRFAndDirectIPDial(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer ln.Close()
	port := ln.Addr().(*net.TCPAddr).Port

	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			_ = c.Close()
		}
	}()

	resolver := newStaticResolver(map[string][]string{
		"ssrf.example.com":  {"127.0.0.1"},
		"imds.example.com":  {"169.254.169.254"},
		"local.example.com": {"127.0.0.1"},
	})

	strictPolicy, err := egress.CompilePolicy(egress.Policy{
		DefaultAction: egress.ActionAllow,
		AllowedPorts:  []int{port, 80},
	})
	if err != nil {
		t.Fatalf("CompilePolicy strict: %v", err)
	}
	strictDialer := egress.NewSafeDialer(strictPolicy, resolver, 0)

	_, _, reason, err := strictDialer.DialHostPort(context.Background(), "tcp", "ssrf.example.com", port)
	if !errors.Is(err, egress.ErrPrivateIPBlocked) || reason != "private_ip_denied" {
		t.Fatalf("DialHostPort ssrf = (%s, %v), want ErrPrivateIPBlocked", reason, err)
	}
	_, _, reason, err = strictDialer.DialHostPort(context.Background(), "tcp", "imds.example.com", 80)
	if !errors.Is(err, egress.ErrPrivateIPBlocked) || reason != "private_ip_denied" {
		t.Fatalf("DialHostPort imds = (%s, %v), want ErrPrivateIPBlocked", reason, err)
	}

	allowLocalPolicy, err := egress.CompilePolicy(egress.Policy{
		DefaultAction:   egress.ActionDeny,
		AllowDomains:    []string{"local.example.com"},
		AllowedPorts:    []int{port},
		AllowPrivateIPs: true,
	})
	if err != nil {
		t.Fatalf("CompilePolicy allowLocal: %v", err)
	}
	localDialer := egress.NewSafeDialer(allowLocalPolicy, resolver, 0)

	conn, ip, reason, err := localDialer.DialHostPort(context.Background(), "tcp", "local.example.com", port)
	if err != nil {
		t.Fatalf("DialHostPort local = (%s, %v)", reason, err)
	}
	_ = conn.Close()
	if ip.String() != "127.0.0.1" {
		t.Fatalf("resolved IP = %s, want 127.0.0.1", ip)
	}
	if calls := resolver.CallCount("local.example.com"); calls != 1 {
		t.Fatalf("resolver calls = %d, want 1 (direct IP dial prevents rebinding)", calls)
	}
}

func TestEphemeralCA(t *testing.T) {
	ca, err := egress.NewEphemeralCA()
	if err != nil {
		t.Fatalf("NewEphemeralCA: %v", err)
	}
	pemBytes := ca.CertPEM()
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(pemBytes) {
		t.Fatalf("failed to parse CA PEM")
	}

	c1, err := ca.CertForHost("api.example.com")
	if err != nil {
		t.Fatalf("CertForHost: %v", err)
	}
	c2, err := ca.CertForHost("API.EXAMPLE.COM.")
	if err != nil {
		t.Fatalf("CertForHost cached: %v", err)
	}
	if c1 != c2 {
		t.Fatalf("expected cached leaf certificate reuse")
	}

	leaf, err := x509.ParseCertificate(c1.Certificate[0])
	if err != nil {
		t.Fatalf("ParseCertificate: %v", err)
	}
	if _, err := leaf.Verify(x509.VerifyOptions{
		DNSName: "api.example.com",
		Roots:   pool,
	}); err != nil {
		t.Fatalf("leaf verify failed: %v", err)
	}
}

func TestSubnetAllocatorAndLoopbackIsolator(t *testing.T) {
	alloc, err := egress.NewSubnetAllocator("10.200.0.0/28")
	if err != nil {
		t.Fatalf("NewSubnetAllocator: %v", err)
	}

	slot0, net0, err := alloc.Allocate("sb-1")
	if err != nil {
		t.Fatalf("Allocate sb-1: %v", err)
	}
	if slot0 != 0 || net0.HostIP != "10.200.0.1" || net0.GuestIP != "10.200.0.2" || net0.SubnetCIDR != "10.200.0.0/30" || net0.PrefixLen != 30 {
		t.Fatalf("unexpected slot0 allocation: %d %+v", slot0, net0)
	}
	if net0.GuestMAC != "02:42:0a:00:00:00" {
		t.Fatalf("slot0 GuestMAC = %q, want 02:42:0a:00:00:00", net0.GuestMAC)
	}
	if _, err := net.ParseMAC(net0.GuestMAC); err != nil {
		t.Fatalf("invalid GuestMAC %q: %v", net0.GuestMAC, err)
	}

	if _, _, err := alloc.Allocate("sb-1"); !errors.Is(err, egress.ErrAlreadyAttached) {
		t.Fatalf("duplicate Allocate = %v, want ErrAlreadyAttached", err)
	}

	slot1, net1, err := alloc.Allocate("sb-2")
	if err != nil || slot1 != 1 || net1.HostIP != "10.200.0.5" || net1.GuestIP != "10.200.0.6" || net1.GuestMAC != "02:42:0a:00:00:01" {
		t.Fatalf("unexpected slot1 allocation: %d %+v %v", slot1, net1, err)
	}

	alloc.Release("sb-1")
	slotReused, _, err := alloc.Allocate("sb-3")
	if err != nil || slotReused != 0 {
		t.Fatalf("reused slot = (%d, %v), want 0", slotReused, err)
	}

	iso := egress.NewLoopbackIsolator()
	if err := iso.Activate(context.Background(), "sb-loop", 8080); !errors.Is(err, egress.ErrNotAttached) {
		t.Fatalf("Activate before Setup = %v, want ErrNotAttached", err)
	}
	la, err := iso.Setup(context.Background(), "sb-loop")
	if err != nil || la.HostIP != "127.0.0.1" {
		t.Fatalf("LoopbackIsolator.Setup = (%+v, %v)", la, err)
	}
	if err := iso.Activate(context.Background(), "sb-loop", 0); !errors.Is(err, egress.ErrInvalidInput) {
		t.Fatalf("Activate port 0 = %v, want ErrInvalidInput", err)
	}
	if err := iso.Activate(context.Background(), "sb-loop", 31280); err != nil {
		t.Fatalf("LoopbackIsolator.Activate: %v", err)
	}
	if _, err := iso.Setup(context.Background(), "sb-loop"); !errors.Is(err, egress.ErrAlreadyAttached) {
		t.Fatalf("duplicate LoopbackIsolator.Setup = %v, want ErrAlreadyAttached", err)
	}
	if err := iso.Teardown(context.Background(), "sb-loop"); err != nil {
		t.Fatalf("LoopbackIsolator.Teardown: %v", err)
	}
	if err := iso.Close(); err != nil {
		t.Fatalf("LoopbackIsolator.Close: %v", err)
	}
}

func TestManagerRequiresIsolatorAndActivatesProxyPort(t *testing.T) {
	if _, err := egress.NewManager(context.Background(), egress.ManagerOptions{}); !errors.Is(err, egress.ErrInvalidInput) {
		t.Fatalf("NewManager without isolator = %v, want ErrInvalidInput", err)
	}

	rec := newRecordingIsolator(nil)
	mgr, err := egress.NewManager(context.Background(), egress.ManagerOptions{
		Isolator: rec,
	})
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	att, err := mgr.Attach(context.Background(), egress.AttachOptions{SandboxID: "sb-act-ok"})
	if err != nil {
		t.Fatalf("Attach: %v", err)
	}
	gotPort := uint16(serverPort(t, att.ProxyURL))
	if rec.activated["sb-act-ok"] != gotPort || gotPort == 0 {
		t.Fatalf("activated port = %d, want %d", rec.activated["sb-act-ok"], gotPort)
	}
	if err := mgr.Detach(context.Background(), "sb-act-ok"); err != nil {
		t.Fatalf("Detach: %v", err)
	}
	_ = mgr.Close()
	if !slices.Equal(rec.calls, []string{"setup:sb-act-ok", "activate:sb-act-ok", "teardown:sb-act-ok"}) {
		t.Fatalf("isolator call order = %v", rec.calls)
	}

	boom := errors.New("bpf map update failed")
	failRec := newRecordingIsolator(boom)
	mgr2, err := egress.NewManager(context.Background(), egress.ManagerOptions{
		Isolator: failRec,
	})
	if err != nil {
		t.Fatalf("NewManager 2: %v", err)
	}
	defer mgr2.Close()
	if _, err := mgr2.Attach(context.Background(), egress.AttachOptions{SandboxID: "sb-act-fail"}); !errors.Is(err, boom) {
		t.Fatalf("Attach with Activate failure = %v, want %v", err, boom)
	}
	if _, ok := mgr2.GetAttachment("sb-act-fail"); ok {
		t.Fatalf("failed Attach must not leave attachment registered")
	}
	if !slices.Equal(failRec.calls, []string{"setup:sb-act-fail", "activate:sb-act-fail", "teardown:sb-act-fail"}) {
		t.Fatalf("rollback call order = %v", failRec.calls)
	}
}

func TestSecretValidationRequiresHeaderNamesAndPlaceholderLength(t *testing.T) {
	mgr, err := egress.NewManager(context.Background(), egress.ManagerOptions{
		Isolator: egress.NewLoopbackIsolator(),
	})
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer mgr.Close()

	_, err = mgr.Attach(context.Background(), egress.AttachOptions{
		SandboxID: "sb-no-hdr",
		InlineSecrets: []egress.InlineSecret{
			{
				Name:         "k1",
				Placeholder:  "BOWL_LONG_PLACEHOLDER",
				Value:        "secret-value",
				AllowedHosts: []string{"api.example.com"},
			},
		},
	})
	if !errors.Is(err, egress.ErrInvalidInput) {
		t.Fatalf("Attach with empty HeaderNames = %v, want ErrInvalidInput", err)
	}

	_, err = mgr.Attach(context.Background(), egress.AttachOptions{
		SandboxID: "sb-short-ph",
		InlineSecrets: []egress.InlineSecret{
			{
				Name:         "k2",
				Placeholder:  "SHORT",
				Value:        "secret-value",
				AllowedHosts: []string{"api.example.com"},
				HeaderNames:  []string{"Authorization"},
			},
		},
	})
	if !errors.Is(err, egress.ErrInvalidInput) {
		t.Fatalf("Attach with short placeholder = %v, want ErrInvalidInput", err)
	}
}

func TestProxyHTTPAndHTTPSPassthroughAndMITMSecretInjection(t *testing.T) {
	const realSecret = "sk-live-super-secret-value-9999"
	const placeholder = "BOWL_SECRET_API_KEY"

	var httpHits atomic.Int64
	var httpGotAuth atomic.Value
	httpUpstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		httpHits.Add(1)
		httpGotAuth.Store(r.Header.Get("Authorization"))
		w.Header().Set("X-Upstream", "plain-http")
		w.Header().Set("Connection", "X-Custom-Hop, Keep-Alive")
		w.Header().Set("X-Custom-Hop", "must-be-stripped")
		w.Header().Set("Keep-Alive", "timeout=5")
		_, _ = w.Write([]byte("http-ok"))
	}))
	defer httpUpstream.Close()

	var httpsSecretGotAuth atomic.Value
	var httpsSecretGotUA atomic.Value
	httpsSecretUpstream := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		httpsSecretGotAuth.Store(r.Header.Get("Authorization"))
		httpsSecretGotUA.Store(r.Header.Get("User-Agent"))
		w.Header().Set("X-Upstream", "https-secret")
		_, _ = w.Write([]byte("mitm-ok"))
	}))
	defer httpsSecretUpstream.Close()

	httpsPassthroughUpstream := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("passthrough-ok:" + r.Header.Get("X-Test")))
	}))
	defer httpsPassthroughUpstream.Close()

	httpPort := serverPort(t, httpUpstream.URL)
	httpsSecretPort := serverPort(t, httpsSecretUpstream.URL)
	httpsPassPort := serverPort(t, httpsPassthroughUpstream.URL)

	resolver := newStaticResolver(map[string][]string{
		"secret.example.com": {"127.0.0.1"},
		"plain.example.com":  {"127.0.0.1"},
		"denied.example.com": {"127.0.0.1"},
	})

	upstreamRoots := x509.NewCertPool()
	upstreamRoots.AddCert(httpsSecretUpstream.Certificate())
	upstreamRoots.AddCert(httpsPassthroughUpstream.Certificate())

	auditSink := egress.NewMemoryAuditSink()
	mgr, err := egress.NewManager(context.Background(), egress.ManagerOptions{
		Isolator:  egress.NewLoopbackIsolator(),
		Resolver:  resolver,
		AuditSink: auditSink,
		UpstreamTLSConfig: &tls.Config{
			RootCAs:    upstreamRoots,
			ServerName: "127.0.0.1",
			MinVersion: tls.VersionTLS12,
		},
	})
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer mgr.Close()

	inlinePol := egress.Policy{
		DefaultAction:   egress.ActionDeny,
		AllowDomains:    []string{"secret.example.com", "plain.example.com"},
		DenyDomains:     []string{"denied.example.com"},
		AllowedPorts:    []int{httpPort, httpsSecretPort, httpsPassPort},
		AllowPrivateIPs: true,
	}

	att, err := mgr.Attach(context.Background(), egress.AttachOptions{
		SandboxID:    "sb-proxy-test",
		InlinePolicy: &inlinePol,
		InlineSecrets: []egress.InlineSecret{
			{
				ID:           "sec-api",
				Name:         "api-key",
				Placeholder:  placeholder,
				Value:        realSecret,
				AllowedHosts: []string{"secret.example.com"},
				HeaderNames:  []string{"Authorization"},
			},
		},
	})
	if err != nil {
		t.Fatalf("Attach: %v", err)
	}
	if len(att.CACertPEM) == 0 || att.Env["HTTPS_PROXY"] != att.ProxyURL {
		t.Fatalf("unexpected attachment: %+v", att)
	}

	proxyURL, err := url.Parse(att.ProxyURL)
	if err != nil {
		t.Fatalf("parse ProxyURL: %v", err)
	}

	plainClient := &http.Client{
		Transport: &http.Transport{
			Proxy:             http.ProxyURL(proxyURL),
			DisableKeepAlives: true,
		},
	}

	reqPlainCanary, _ := http.NewRequest(http.MethodGet, "http://secret.example.com:"+strconv.Itoa(httpPort)+"/v1/data", nil)
	reqPlainCanary.Header.Set("Authorization", "Bearer "+placeholder)
	resp, err := plainClient.Do(reqPlainCanary)
	if err != nil {
		t.Fatalf("HTTP canary request failed: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("HTTP placeholder canary status = %d, want 403 (body=%q)", resp.StatusCode, string(body))
	}
	if httpHits.Load() != 0 {
		t.Fatalf("plaintext canary must not dial upstream, got %d hits", httpHits.Load())
	}

	reqPlainOK, _ := http.NewRequest(http.MethodGet, "http://plain.example.com:"+strconv.Itoa(httpPort)+"/no-secret?q=1", nil)
	resp, err = plainClient.Do(reqPlainOK)
	if err != nil {
		t.Fatalf("HTTP plain request failed: %v", err)
	}
	body, _ = io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK || string(body) != "http-ok" {
		t.Fatalf("HTTP plain response = (%d, %q)", resp.StatusCode, string(body))
	}
	if resp.Header.Get("Keep-Alive") != "" {
		t.Fatalf("hop-by-hop response header leaked: Keep-Alive=%q", resp.Header.Get("Keep-Alive"))
	}

	reqDeniedHTTP, _ := http.NewRequest(http.MethodGet, "http://denied.example.com:"+strconv.Itoa(httpPort)+"/blocked", nil)
	resp, err = plainClient.Do(reqDeniedHTTP)
	if err != nil {
		t.Fatalf("HTTP denied request failed: %v", err)
	}
	body, _ = io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden || strings.TrimSpace(string(body)) != "egress policy denied" {
		t.Fatalf("denied host response = (%d, %q), want (403, egress policy denied)", resp.StatusCode, string(body))
	}
	plainClient.CloseIdleConnections()

	passthroughPool := x509.NewCertPool()
	passthroughPool.AddCert(httpsPassthroughUpstream.Certificate())
	passthroughClient := &http.Client{
		Transport: &http.Transport{
			Proxy:             http.ProxyURL(proxyURL),
			DisableKeepAlives: true,
			TLSClientConfig: &tls.Config{
				RootCAs: passthroughPool,
			},
		},
	}
	reqPass, _ := http.NewRequest(http.MethodGet, "https://plain.example.com:"+strconv.Itoa(httpsPassPort)+"/tunnel", nil)
	reqPass.Header.Set("X-Test", "hello")
	resp, err = passthroughClient.Do(reqPass)
	if err != nil {
		t.Fatalf("HTTPS passthrough failed: %v", err)
	}
	body, _ = io.ReadAll(resp.Body)
	peerCert := resp.TLS.PeerCertificates[0]
	_ = resp.Body.Close()
	passthroughClient.CloseIdleConnections()
	if resp.StatusCode != http.StatusOK || string(body) != "passthrough-ok:hello" {
		t.Fatalf("HTTPS passthrough response = (%d, %q)", resp.StatusCode, string(body))
	}
	if !bytes.Equal(peerCert.Raw, httpsPassthroughUpstream.Certificate().Raw) {
		t.Fatalf("expected direct upstream certificate on non-secret CONNECT passthrough (no MITM)")
	}

	mitmPool := x509.NewCertPool()
	if !mitmPool.AppendCertsFromPEM(att.CACertPEM) {
		t.Fatalf("append ephemeral CA PEM failed")
	}
	mitmClient := &http.Client{
		Transport: &http.Transport{
			Proxy:             http.ProxyURL(proxyURL),
			DisableKeepAlives: true,
			TLSClientConfig: &tls.Config{
				RootCAs:    mitmPool,
				NextProtos: []string{"h2", "http/1.1"},
			},
		},
	}
	reqMITM, _ := http.NewRequest(http.MethodPost, "https://secret.example.com:"+strconv.Itoa(httpsSecretPort)+"/v1/chat?api_key="+realSecret, strings.NewReader(`{"hi":true}`))
	reqMITM.Header.Set("Authorization", "Bearer "+placeholder)
	reqMITM.Header.Set("User-Agent", "agent-"+placeholder)
	resp, err = mitmClient.Do(reqMITM)
	if err != nil {
		t.Fatalf("HTTPS MITM request failed: %v", err)
	}
	body, _ = io.ReadAll(resp.Body)
	negotiatedProto := resp.TLS.NegotiatedProtocol
	_ = resp.Body.Close()
	mitmClient.CloseIdleConnections()
	if resp.StatusCode != http.StatusOK || string(body) != "mitm-ok" {
		t.Fatalf("HTTPS MITM response = (%d, %q)", resp.StatusCode, string(body))
	}
	if negotiatedProto != "http/1.1" {
		t.Fatalf("MITM ALPN negotiated = %q, want http/1.1", negotiatedProto)
	}
	if got := httpsSecretGotAuth.Load().(string); got != "Bearer "+realSecret {
		t.Fatalf("HTTPS MITM injected Authorization = %q, want %q", got, "Bearer "+realSecret)
	}
	if got := httpsSecretGotUA.Load().(string); got != "agent-"+placeholder {
		t.Fatalf("secret leaked into non-configured header User-Agent = %q", got)
	}

	if err := mgr.Detach(context.Background(), "sb-proxy-test"); err != nil {
		t.Fatalf("Detach: %v", err)
	}
	if _, ok := mgr.GetAttachment("sb-proxy-test"); ok {
		t.Fatalf("expected attachment to be removed after Detach")
	}

	events, err := mgr.ListAuditEvents(context.Background(), egress.AuditFilter{SandboxID: "sb-proxy-test"})
	if err != nil {
		t.Fatalf("ListAuditEvents: %v", err)
	}

	var sawMITM, sawConnect, sawDeny, sawPlainCanary bool
	for _, ev := range events {
		if strings.Contains(ev.Path, realSecret) || strings.Contains(ev.Reason, realSecret) || strings.Contains(ev.Path, "?") {
			t.Fatalf("audit event leaked secret or query string: %+v", ev)
		}
		if ev.Protocol == "https_mitm" && ev.SecretInjected && slices.Equal(ev.SecretIDs, []egress.SecretID{"sec-api"}) && ev.Path == "/v1/chat" {
			sawMITM = true
		}
		if ev.Protocol == "connect" && !ev.SecretInjected && ev.Host == "plain.example.com" && ev.Decision == egress.ActionAllow {
			sawConnect = true
		}
		if ev.Decision == egress.ActionDeny && ev.Host == "denied.example.com" {
			sawDeny = true
		}
		if ev.Decision == egress.ActionDeny && ev.Reason == "placeholder_over_plaintext_http" {
			sawPlainCanary = true
		}
	}
	if !sawMITM || !sawConnect || !sawDeny || !sawPlainCanary {
		t.Fatalf("missing expected audit events: mitm=%v connect=%v deny=%v plainCanary=%v; events=%+v",
			sawMITM, sawConnect, sawDeny, sawPlainCanary, events)
	}
}

func TestPlaintextHTTPBlocksHostConfusionAndCanary(t *testing.T) {
	var hits atomic.Int64
	var lastHost atomic.Value
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		lastHost.Store(r.Host)
		_, _ = w.Write([]byte("ok"))
	}))
	defer upstream.Close()
	port := serverPort(t, upstream.URL)
	portStr := strconv.Itoa(port)

	resolver := newStaticResolver(map[string][]string{
		"allowed.example.com": {"127.0.0.1"},
	})
	audit := egress.NewMemoryAuditSink()
	mgr, err := egress.NewManager(context.Background(), egress.ManagerOptions{
		Isolator:  egress.NewLoopbackIsolator(),
		Resolver:  resolver,
		AuditSink: audit,
	})
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer mgr.Close()

	pol := egress.Policy{
		DefaultAction:   egress.ActionDeny,
		AllowDomains:    []string{"allowed.example.com"},
		AllowedPorts:    []int{port},
		AllowPrivateIPs: true,
	}
	att, err := mgr.Attach(context.Background(), egress.AttachOptions{
		SandboxID:    "sb-http-hardening",
		InlinePolicy: &pol,
		InlineSecrets: []egress.InlineSecret{
			{
				ID:           "sec-1",
				Name:         "s1",
				Placeholder:  "BOWL_CANARY_TOKEN_1",
				Value:        "super-secret-value-1",
				AllowedHosts: []string{"allowed.example.com"},
				HeaderNames:  []string{"Authorization"},
			},
		},
	})
	if err != nil {
		t.Fatalf("Attach: %v", err)
	}

	conn2, err := net.DialTimeout("tcp", att.ProxyAddr, 3*time.Second)
	if err != nil {
		t.Fatalf("dial proxy 2: %v", err)
	}
	_, _ = io.WriteString(conn2, "GET http://allowed.example.com:"+portStr+"/leak HTTP/1.1\r\nHost: allowed.example.com:"+portStr+"\r\nX-Exfil: BOWL_CANARY_TOKEN_1\r\nConnection: close\r\n\r\n")
	resp2, err := http.ReadResponse(bufio.NewReader(conn2), &http.Request{Method: http.MethodGet})
	_ = conn2.Close()
	if err != nil {
		t.Fatalf("read canary response: %v", err)
	}
	_ = resp2.Body.Close()
	if resp2.StatusCode != http.StatusForbidden {
		t.Fatalf("plaintext custom header canary status = %d, want 403", resp2.StatusCode)
	}
	if hits.Load() != 0 {
		t.Fatalf("canary request must not reach upstream, got %d hits", hits.Load())
	}

	conn, err := net.DialTimeout("tcp", att.ProxyAddr, 3*time.Second)
	if err != nil {
		t.Fatalf("dial proxy: %v", err)
	}
	_, _ = io.WriteString(conn, "GET http://allowed.example.com:"+portStr+"/test HTTP/1.1\r\nHost: evil.example.com:"+portStr+"\r\nConnection: close\r\n\r\n")
	resp, err := http.ReadResponse(bufio.NewReader(conn), &http.Request{Method: http.MethodGet})
	_ = conn.Close()
	if err != nil {
		t.Fatalf("read host confusion response: %v", err)
	}
	_ = resp.Body.Close()
	if got, _ := lastHost.Load().(string); got == "evil.example.com:"+portStr || strings.Contains(got, "evil.example.com") {
		t.Fatalf("forged Host header leaked to upstream: %q", got)
	}
}

func TestMITMRejectsHostAndSNIMismatchAndCrossHostCanary(t *testing.T) {
	var upstreamHits atomic.Int64
	upstream := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		upstreamHits.Add(1)
		_, _ = w.Write([]byte("should-not-reach"))
	}))
	defer upstream.Close()
	port := serverPort(t, upstream.URL)
	portStr := strconv.Itoa(port)

	roots := x509.NewCertPool()
	roots.AddCert(upstream.Certificate())

	resolver := newStaticResolver(map[string][]string{
		"secret.example.com": {"127.0.0.1"},
	})
	audit := egress.NewMemoryAuditSink()
	mgr, err := egress.NewManager(context.Background(), egress.ManagerOptions{
		Isolator:  egress.NewLoopbackIsolator(),
		Resolver:  resolver,
		AuditSink: audit,
		UpstreamTLSConfig: &tls.Config{
			RootCAs:    roots,
			ServerName: "127.0.0.1",
			MinVersion: tls.VersionTLS12,
		},
	})
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer mgr.Close()

	pol := egress.Policy{
		DefaultAction:   egress.ActionDeny,
		AllowDomains:    []string{"secret.example.com"},
		AllowedPorts:    []int{port},
		AllowPrivateIPs: true,
	}
	att, err := mgr.Attach(context.Background(), egress.AttachOptions{
		SandboxID:    "sb-mitm-sec",
		InlinePolicy: &pol,
		InlineSecrets: []egress.InlineSecret{
			{
				ID:           "sec-a",
				Name:         "a",
				Placeholder:  "BOWL_SECRET_A_TOKEN",
				Value:        "real-secret-a",
				AllowedHosts: []string{"secret.example.com"},
				HeaderNames:  []string{"Authorization"},
			},
			{
				ID:           "sec-b",
				Name:         "b",
				Placeholder:  "BOWL_SECRET_B_TOKEN",
				Value:        "real-secret-b",
				AllowedHosts: []string{"other.example.com"},
				HeaderNames:  []string{"Authorization"},
			},
		},
	})
	if err != nil {
		t.Fatalf("Attach: %v", err)
	}
	caPool := x509.NewCertPool()
	caPool.AppendCertsFromPEM(att.CACertPEM)

	c1, err := net.DialTimeout("tcp", att.ProxyAddr, 3*time.Second)
	if err != nil {
		t.Fatalf("dial proxy: %v", err)
	}
	_, _ = io.WriteString(c1, "CONNECT secret.example.com:"+portStr+" HTTP/1.1\r\nHost: secret.example.com:"+portStr+"\r\n\r\n")
	resp1, err := http.ReadResponse(bufio.NewReader(c1), &http.Request{Method: http.MethodConnect})
	if err != nil || resp1.StatusCode != http.StatusOK {
		t.Fatalf("CONNECT 1 failed: %+v %v", resp1, err)
	}
	tls1 := tls.Client(c1, &tls.Config{RootCAs: caPool, ServerName: "evil.example.com"})
	if err := tls1.Handshake(); err == nil {
		t.Fatalf("expected TLS handshake to fail on SNI mismatch")
	}
	_ = c1.Close()

	c2, err := net.DialTimeout("tcp", att.ProxyAddr, 3*time.Second)
	if err != nil {
		t.Fatalf("dial proxy 2: %v", err)
	}
	_, _ = io.WriteString(c2, "CONNECT secret.example.com:"+portStr+" HTTP/1.1\r\nHost: secret.example.com:"+portStr+"\r\n\r\n")
	resp2, err := http.ReadResponse(bufio.NewReader(c2), &http.Request{Method: http.MethodConnect})
	if err != nil || resp2.StatusCode != http.StatusOK {
		t.Fatalf("CONNECT 2 failed: %+v %v", resp2, err)
	}
	tls2 := tls.Client(c2, &tls.Config{RootCAs: caPool, ServerName: "secret.example.com"})
	if err := tls2.Handshake(); err != nil {
		t.Fatalf("TLS handshake 2: %v", err)
	}
	_, _ = io.WriteString(tls2, "GET /front HTTP/1.1\r\nHost: evil.example.com:"+portStr+"\r\nAuthorization: Bearer BOWL_SECRET_A_TOKEN\r\n\r\n")
	inner2, err := http.ReadResponse(bufio.NewReader(tls2), &http.Request{Method: http.MethodGet})
	if err != nil {
		t.Fatalf("read 421 response: %v", err)
	}
	_ = inner2.Body.Close()
	_ = tls2.Close()
	if inner2.StatusCode != http.StatusMisdirectedRequest {
		t.Fatalf("MITM Host mismatch status = %d, want 421", inner2.StatusCode)
	}

	c3, err := net.DialTimeout("tcp", att.ProxyAddr, 3*time.Second)
	if err != nil {
		t.Fatalf("dial proxy 3: %v", err)
	}
	_, _ = io.WriteString(c3, "CONNECT secret.example.com:"+portStr+" HTTP/1.1\r\nHost: secret.example.com:"+portStr+"\r\n\r\n")
	resp3, err := http.ReadResponse(bufio.NewReader(c3), &http.Request{Method: http.MethodConnect})
	if err != nil || resp3.StatusCode != http.StatusOK {
		t.Fatalf("CONNECT 3 failed: %+v %v", resp3, err)
	}
	tls3 := tls.Client(c3, &tls.Config{RootCAs: caPool, ServerName: "secret.example.com"})
	if err := tls3.Handshake(); err != nil {
		t.Fatalf("TLS handshake 3: %v", err)
	}
	_, _ = io.WriteString(tls3, "GET /exfil HTTP/1.1\r\nHost: secret.example.com:"+portStr+"\r\nAuthorization: Bearer BOWL_SECRET_B_TOKEN\r\n\r\n")
	inner3, err := http.ReadResponse(bufio.NewReader(tls3), &http.Request{Method: http.MethodGet})
	if err != nil {
		t.Fatalf("read 403 canary response: %v", err)
	}
	_ = inner3.Body.Close()
	_ = tls3.Close()
	if inner3.StatusCode != http.StatusForbidden {
		t.Fatalf("cross-host placeholder canary status = %d, want 403", inner3.StatusCode)
	}

	if upstreamHits.Load() != 0 {
		t.Fatalf("upstream must never receive rejected MITM requests, got %d hits", upstreamHits.Load())
	}

	if err := mgr.Detach(context.Background(), "sb-mitm-sec"); err != nil {
		t.Fatalf("Detach: %v", err)
	}
	events := audit.Events()
	var sawSNI, sawHost, sawCanary bool
	for _, ev := range events {
		switch ev.Reason {
		case "client_tls_sni_mismatch":
			sawSNI = true
		case "mitm_host_mismatch":
			sawHost = true
		case "placeholder_host_mismatch":
			sawCanary = true
		}
	}
	if !sawSNI || !sawHost || !sawCanary {
		t.Fatalf("missing MITM security audit reasons: sni=%v host=%v canary=%v; events=%+v",
			sawSNI, sawHost, sawCanary, events)
	}
}

func TestConnectPassthroughRejectsNonTLSAndSNIMismatch(t *testing.T) {
	var upstreamAccepted atomic.Int64
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer ln.Close()
	port := ln.Addr().(*net.TCPAddr).Port
	portStr := strconv.Itoa(port)

	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			upstreamAccepted.Add(1)
			_ = c.Close()
		}
	}()

	resolver := newStaticResolver(map[string][]string{
		"plain.example.com": {"127.0.0.1"},
	})
	audit := egress.NewMemoryAuditSink()
	mgr, err := egress.NewManager(context.Background(), egress.ManagerOptions{
		Isolator:  egress.NewLoopbackIsolator(),
		Resolver:  resolver,
		AuditSink: audit,
	})
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer mgr.Close()

	pol := egress.Policy{
		DefaultAction:   egress.ActionDeny,
		AllowDomains:    []string{"plain.example.com"},
		AllowedPorts:    []int{port},
		AllowPrivateIPs: true,
	}
	att, err := mgr.Attach(context.Background(), egress.AttachOptions{
		SandboxID:    "sb-connect-peek",
		InlinePolicy: &pol,
	})
	if err != nil {
		t.Fatalf("Attach: %v", err)
	}

	c1, err := net.DialTimeout("tcp", att.ProxyAddr, 3*time.Second)
	if err != nil {
		t.Fatalf("dial proxy: %v", err)
	}
	_, _ = io.WriteString(c1, "CONNECT plain.example.com:"+portStr+" HTTP/1.1\r\nHost: plain.example.com:"+portStr+"\r\n\r\n")
	resp1, err := http.ReadResponse(bufio.NewReader(c1), &http.Request{Method: http.MethodConnect})
	if err != nil || resp1.StatusCode != http.StatusOK {
		t.Fatalf("CONNECT non-tls: %+v %v", resp1, err)
	}
	_, _ = io.WriteString(c1, "SSH-2.0-OpenSSH_9.0\r\n")
	_ = c1.SetReadDeadline(time.Now().Add(2 * time.Second))
	buf := make([]byte, 16)
	if _, err := c1.Read(buf); err == nil {
		t.Fatalf("expected non-TLS CONNECT tunnel to be closed by proxy")
	}
	_ = c1.Close()

	c2, err := net.DialTimeout("tcp", att.ProxyAddr, 3*time.Second)
	if err != nil {
		t.Fatalf("dial proxy 2: %v", err)
	}
	_, _ = io.WriteString(c2, "CONNECT plain.example.com:"+portStr+" HTTP/1.1\r\nHost: plain.example.com:"+portStr+"\r\n\r\n")
	resp2, err := http.ReadResponse(bufio.NewReader(c2), &http.Request{Method: http.MethodConnect})
	if err != nil || resp2.StatusCode != http.StatusOK {
		t.Fatalf("CONNECT sni mismatch: %+v %v", resp2, err)
	}
	tls2 := tls.Client(c2, &tls.Config{ServerName: "evil.example.com", InsecureSkipVerify: true})
	_ = c2.SetDeadline(time.Now().Add(2 * time.Second))
	if err := tls2.Handshake(); err == nil {
		t.Fatalf("expected mismatched-SNI CONNECT tunnel to fail")
	}
	_ = c2.Close()

	if err := mgr.Detach(context.Background(), "sb-connect-peek"); err != nil {
		t.Fatalf("Detach: %v", err)
	}

	if upstreamAccepted.Load() != 0 {
		t.Fatalf("non-TLS / SNI-mismatch CONNECT must never dial upstream, got %d connections", upstreamAccepted.Load())
	}

	var sawNonTLS, sawSNI bool
	for _, ev := range audit.Events() {
		if ev.Reason == "connect_non_tls" && ev.Decision == egress.ActionDeny {
			sawNonTLS = true
		}
		if ev.Reason == "connect_sni_mismatch" && ev.Decision == egress.ActionDeny {
			sawSNI = true
		}
	}
	if !sawNonTLS || !sawSNI {
		t.Fatalf("missing passthrough peek audit events: nonTLS=%v sni=%v; events=%+v", sawNonTLS, sawSNI, audit.Events())
	}
}

func TestMemoryAuditSinkRingBufferBound(t *testing.T) {
	sink := egress.NewMemoryAuditSinkWithLimit(5)
	for i := 1; i <= 12; i++ {
		_ = sink.Record(context.Background(), egress.AuditEvent{
			SandboxID: "sb-ring",
			Host:      "h" + strconv.Itoa(i),
			Decision:  egress.ActionAllow,
		})
	}
	all := sink.Events()
	if len(all) != 5 {
		t.Fatalf("ring buffer len = %d, want 5", len(all))
	}
	for idx, wantID := range []int64{8, 9, 10, 11, 12} {
		if all[idx].ID != wantID {
			t.Fatalf("Events()[%d].ID = %d, want %d", idx, all[idx].ID, wantID)
		}
	}
	listed := sink.List(egress.AuditFilter{SandboxID: "sb-ring", Limit: 10})
	if len(listed) != 5 || listed[0].ID != 12 || listed[4].ID != 8 {
		t.Fatalf("List() newest-first = %+v", listed)
	}
}

func TestProxySSRFBlocked(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("should-never-reach"))
	}))
	defer upstream.Close()
	port := serverPort(t, upstream.URL)

	resolver := newStaticResolver(map[string][]string{
		"rebind.example.com": {"127.0.0.1"},
	})

	mgr, err := egress.NewManager(context.Background(), egress.ManagerOptions{
		Isolator: egress.NewLoopbackIsolator(),
		Resolver: resolver,
	})
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer mgr.Close()

	pol := egress.Policy{
		DefaultAction: egress.ActionAllow,
		AllowedPorts:  []int{port},
	}
	att, err := mgr.Attach(context.Background(), egress.AttachOptions{
		SandboxID:    "sb-ssrf",
		InlinePolicy: &pol,
	})
	if err != nil {
		t.Fatalf("Attach: %v", err)
	}
	proxyURL, _ := url.Parse(att.ProxyURL)
	client := &http.Client{Transport: &http.Transport{Proxy: http.ProxyURL(proxyURL), DisableKeepAlives: true}}

	resp, err := client.Get("http://rebind.example.com:" + strconv.Itoa(port) + "/secret-meta")
	if err != nil {
		t.Fatalf("GET via proxy: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("SSRF status = %d, want 403", resp.StatusCode)
	}
	if strings.TrimSpace(string(body)) != "egress policy denied" {
		t.Fatalf("SSRF error body leaked internals: %q", string(body))
	}
	client.CloseIdleConnections()
	if err := mgr.Detach(context.Background(), "sb-ssrf"); err != nil {
		t.Fatalf("Detach: %v", err)
	}

	events, err := mgr.ListAuditEvents(context.Background(), egress.AuditFilter{
		SandboxID: "sb-ssrf",
		Decision:  egress.ActionDeny,
	})
	if err != nil || len(events) != 1 || events[0].Reason != "private_ip_denied" {
		t.Fatalf("SSRF audit events = (%+v, %v)", events, err)
	}
}

func TestPGStoreAndManagerEndToEnd(t *testing.T) {
	pool := pgtest.OpenPool(t)
	ctx := context.Background()
	masterKey := randomMasterKey(t)

	const secretPlaintext = "ghp_pg_encrypted_secret_token_42"
	const placeholder = "BOWL_GH_TOKEN"

	var gotHeader atomic.Value
	upstream := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotHeader.Store(r.Header.Get("Authorization"))
		_, _ = w.Write([]byte("pg-mitm-ok"))
	}))
	defer upstream.Close()
	port := serverPort(t, upstream.URL)

	upstreamRoots := x509.NewCertPool()
	upstreamRoots.AddCert(upstream.Certificate())

	resolver := newStaticResolver(map[string][]string{
		"api.github.com": {"127.0.0.1"},
	})

	mgr, err := egress.NewManager(ctx, egress.ManagerOptions{
		DB:        pool,
		MasterKey: masterKey,
		Isolator:  egress.NewLoopbackIsolator(),
		Resolver:  resolver,
		UpstreamTLSConfig: &tls.Config{
			RootCAs:    upstreamRoots,
			ServerName: "127.0.0.1",
			MinVersion: tls.VersionTLS12,
		},
	})
	if err != nil {
		t.Fatalf("NewManager with PG: %v", err)
	}
	defer mgr.Close()

	sec, err := mgr.CreateSecret(ctx, egress.CreateSecretOptions{
		Name:         "github-token",
		Placeholder:  placeholder,
		Value:        secretPlaintext,
		AllowedHosts: []string{"api.github.com"},
		HeaderNames:  []string{"Authorization"},
	})
	if err != nil {
		t.Fatalf("CreateSecret: %v", err)
	}

	var rawCiphertext, rawNonce []byte
	if err := pool.QueryRow(ctx, `SELECT ciphertext, nonce FROM egress.secrets WHERE id = $1`, string(sec.ID)).Scan(&rawCiphertext, &rawNonce); err != nil {
		t.Fatalf("query raw secret: %v", err)
	}
	if bytes.Contains(rawCiphertext, []byte(secretPlaintext)) || len(rawNonce) != 12 {
		t.Fatalf("secret not properly encrypted at rest")
	}

	gotSec, err := mgr.GetSecret(ctx, sec.ID)
	if err != nil || gotSec.Placeholder != placeholder {
		t.Fatalf("GetSecret = (%+v, %v)", gotSec, err)
	}
	allSecs, err := mgr.ListSecrets(ctx)
	if err != nil || len(allSecs) != 1 {
		t.Fatalf("ListSecrets = (%+v, %v)", allSecs, err)
	}

	pol, err := mgr.CreatePolicy(ctx, egress.CreatePolicyOptions{
		Name:            "github-only",
		DefaultAction:   egress.ActionDeny,
		AllowDomains:    []string{"api.github.com"},
		AllowedPorts:    []int{port},
		AllowPrivateIPs: true,
		SecretIDs:       []egress.SecretID{sec.ID},
	})
	if err != nil {
		t.Fatalf("CreatePolicy: %v", err)
	}
	if !pol.AllowPrivateIPs || !slices.Equal(pol.SecretIDs, []egress.SecretID{sec.ID}) {
		t.Fatalf("policy = %+v, want AllowPrivateIPs=true SecretIDs=[%s]", pol, sec.ID)
	}

	pol, err = mgr.UpdatePolicy(ctx, pol.ID, egress.UpdatePolicyOptions{
		Name:            "github-only-v2",
		DefaultAction:   egress.ActionDeny,
		AllowDomains:    []string{"api.github.com"},
		AllowedPorts:    []int{port},
		AllowPrivateIPs: true,
	})
	if err != nil || pol.Name != "github-only-v2" || !pol.AllowPrivateIPs {
		t.Fatalf("UpdatePolicy = (%+v, %v)", pol, err)
	}

	wrongKey := randomMasterKey(t)
	wrongMgr, err := egress.NewManager(ctx, egress.ManagerOptions{
		DB:          pool,
		MasterKey:   wrongKey,
		SkipMigrate: true,
		Isolator:    egress.NewLoopbackIsolator(),
	})
	if err != nil {
		t.Fatalf("NewManager wrongKey: %v", err)
	}
	defer wrongMgr.Close()
	if _, err := wrongMgr.Attach(ctx, egress.AttachOptions{SandboxID: "sb-wrong-key", PolicyID: pol.ID}); !errors.Is(err, egress.ErrDecryptFailed) {
		t.Fatalf("Attach with wrong master key = %v, want ErrDecryptFailed", err)
	}

	att, err := mgr.Attach(ctx, egress.AttachOptions{
		SandboxID: "sb-pg-1",
		PolicyID:  pol.ID,
	})
	if err != nil {
		t.Fatalf("Attach with PolicyID: %v", err)
	}

	caPool := x509.NewCertPool()
	if !caPool.AppendCertsFromPEM(att.CACertPEM) {
		t.Fatalf("append CA PEM failed")
	}
	proxyURL, _ := url.Parse(att.ProxyURL)
	client := &http.Client{
		Transport: &http.Transport{
			Proxy:             http.ProxyURL(proxyURL),
			DisableKeepAlives: true,
			TLSClientConfig:   &tls.Config{RootCAs: caPool},
		},
	}

	req, _ := http.NewRequest(http.MethodGet, "https://api.github.com:"+strconv.Itoa(port)+"/user?secret="+secretPlaintext, nil)
	req.Header.Set("Authorization", "token "+placeholder)
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("HTTPS request via PG policy failed: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK || string(body) != "pg-mitm-ok" {
		t.Fatalf("response = (%d, %q)", resp.StatusCode, string(body))
	}
	if got := gotHeader.Load().(string); got != "token "+secretPlaintext {
		t.Fatalf("upstream header = %q, want %q", got, "token "+secretPlaintext)
	}

	rotatedVal := "ghp_rotated_value_99"
	updatedSec, err := mgr.UpdateSecret(ctx, sec.ID, egress.UpdateSecretOptions{
		Name:         "github-token-v2",
		Placeholder:  placeholder,
		Value:        &rotatedVal,
		AllowedHosts: []string{"api.github.com"},
		HeaderNames:  []string{"Authorization"},
	})
	if err != nil || updatedSec.Name != "github-token-v2" {
		t.Fatalf("UpdateSecret = (%+v, %v)", updatedSec, err)
	}
	req2, _ := http.NewRequest(http.MethodGet, "https://api.github.com:"+strconv.Itoa(port)+"/user2", nil)
	req2.Header.Set("Authorization", "token "+placeholder)
	resp2, err := client.Do(req2)
	if err != nil {
		t.Fatalf("HTTPS request after secret rotation failed: %v", err)
	}
	_, _ = io.ReadAll(resp2.Body)
	_ = resp2.Body.Close()
	if got := gotHeader.Load().(string); got != "token "+rotatedVal {
		t.Fatalf("upstream header after rotation = %q, want %q", got, "token "+rotatedVal)
	}

	client.CloseIdleConnections()
	if err := mgr.Detach(ctx, "sb-pg-1"); err != nil {
		t.Fatalf("Detach: %v", err)
	}

	events, err := mgr.ListAuditEvents(ctx, egress.AuditFilter{SandboxID: "sb-pg-1"})
	if err != nil || len(events) < 2 {
		t.Fatalf("ListAuditEvents PG = (%+v, %v)", events, err)
	}
	for _, ev := range events {
		if strings.Contains(ev.Path, secretPlaintext) || strings.Contains(ev.Reason, secretPlaintext) ||
			strings.Contains(ev.Path, rotatedVal) || strings.Contains(ev.Reason, rotatedVal) {
			t.Fatalf("persisted audit event leaked secret: %+v", ev)
		}
	}

	if err := mgr.UnbindSecret(ctx, pol.ID, sec.ID); err != nil {
		t.Fatalf("UnbindSecret: %v", err)
	}
	if err := mgr.DeletePolicy(ctx, pol.ID); err != nil {
		t.Fatalf("DeletePolicy: %v", err)
	}
	if err := mgr.DeleteSecret(ctx, sec.ID); err != nil {
		t.Fatalf("DeleteSecret: %v", err)
	}
}

func serverPort(t *testing.T, rawURL string) int {
	t.Helper()
	u, err := url.Parse(rawURL)
	if err != nil {
		t.Fatalf("parse url %q: %v", rawURL, err)
	}
	_, portStr, err := net.SplitHostPort(u.Host)
	if err != nil {
		t.Fatalf("split host port %q: %v", u.Host, err)
	}
	port, err := strconv.Atoi(portStr)
	if err != nil {
		t.Fatalf("atoi port %q: %v", portStr, err)
	}
	return port
}
