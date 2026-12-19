package egress

import (
	"bufio"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"net/url"
	"strconv"
	"sync"
	"testing"
	"time"
)

type internalStaticResolver struct {
	records map[string][]netip.Addr
}

func (r *internalStaticResolver) LookupNetIP(_ context.Context, _, host string) ([]netip.Addr, error) {
	ips, ok := r.records[NormalizeHost(host)]
	if !ok {
		return nil, &net.DNSError{Err: "no such host", Name: host, IsNotFound: true}
	}
	return ips, nil
}

func TestEphemeralCACertExpiryAndSNIPinning(t *testing.T) {
	ca, err := NewEphemeralCA()
	if err != nil {
		t.Fatalf("NewEphemeralCA: %v", err)
	}

	now := time.Now().UTC()
	var clockMu sync.Mutex
	ca.now = func() time.Time {
		clockMu.Lock()
		defer clockMu.Unlock()
		return now
	}

	const workers = 16
	certs := make([]*tls.Certificate, workers)
	var wg sync.WaitGroup
	wg.Add(workers)
	for i := 0; i < workers; i++ {
		i := i
		go func() {
			defer wg.Done()
			c, err := ca.CertForHost("api.example.com")
			if err != nil {
				t.Errorf("CertForHost: %v", err)
				return
			}
			certs[i] = c
		}()
	}
	wg.Wait()

	first := certs[0]
	if first == nil {
		t.Fatalf("expected non-nil cert")
	}
	for i := 1; i < workers; i++ {
		if certs[i] != first {
			t.Fatalf("worker %d got different cert pointer; expected singleflight coalescing", i)
		}
	}
	if first.PrivateKey != ca.leafKey {
		t.Fatalf("expected leaf cert to reuse shared CA leafKey")
	}

	clockMu.Lock()
	now = now.Add(10 * time.Hour)
	clockMu.Unlock()
	stillCached, err := ca.CertForHost("api.example.com")
	if err != nil {
		t.Fatalf("CertForHost at +10h: %v", err)
	}
	if stillCached != first {
		t.Fatalf("expected cached cert reuse with >1h headroom")
	}

	clockMu.Lock()
	now = now.Add(65 * time.Minute)
	clockMu.Unlock()
	refreshed, err := ca.CertForHost("api.example.com")
	if err != nil {
		t.Fatalf("CertForHost at +11h05m: %v", err)
	}
	if refreshed == first {
		t.Fatalf("expected expired-headroom cert to be re-minted")
	}

	tlsCfg := ca.TLSConfigForHost("api.example.com")
	if len(tlsCfg.NextProtos) != 1 || tlsCfg.NextProtos[0] != "http/1.1" {
		t.Fatalf("NextProtos = %v, want [http/1.1]", tlsCfg.NextProtos)
	}
	if _, err := tlsCfg.GetCertificate(&tls.ClientHelloInfo{ServerName: "evil.example.com"}); !errors.Is(err, ErrPolicyDenied) {
		t.Fatalf("GetCertificate with mismatched SNI = %v, want ErrPolicyDenied", err)
	}
	ca.mu.RLock()
	_, evilCached := ca.cache["evil.example.com"]
	ca.mu.RUnlock()
	if evilCached {
		t.Fatalf("mismatched SNI must never mint or cache a certificate")
	}

	pinnedCert, err := tlsCfg.GetCertificate(&tls.ClientHelloInfo{ServerName: ""})
	if err != nil {
		t.Fatalf("GetCertificate with empty SNI: %v", err)
	}
	parsed, err := x509.ParseCertificate(pinnedCert.Certificate[0])
	if err != nil {
		t.Fatalf("ParseCertificate: %v", err)
	}
	if len(parsed.DNSNames) != 1 || parsed.DNSNames[0] != "api.example.com" {
		t.Fatalf("pinned cert DNSNames = %v, want [api.example.com]", parsed.DNSNames)
	}
}

func TestLivePolicyAndSecretRevocation(t *testing.T) {
	const (
		placeholder = "BOWL_LIVE_REVOKE_KEY"
		realSecret  = "sk-live-revoke-secret-value"
	)

	var gotAuth atomicString
	upstream := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth.Store(r.Header.Get("Authorization"))
		_, _ = w.Write([]byte("ok"))
	}))
	defer upstream.Close()
	u, _ := url.Parse(upstream.URL)
	_, portStr, _ := net.SplitHostPort(u.Host)
	port, _ := strconv.Atoi(portStr)

	roots := x509.NewCertPool()
	roots.AddCert(upstream.Certificate())

	resolver := &internalStaticResolver{
		records: map[string][]netip.Addr{
			"api.example.com": {netip.MustParseAddr("127.0.0.1")},
		},
	}

	initialPolicy, err := CompilePolicy(Policy{
		DefaultAction:   ActionDeny,
		AllowDomains:    []string{"api.example.com"},
		AllowedPorts:    []int{port},
		AllowPrivateIPs: true,
	})
	if err != nil {
		t.Fatalf("CompilePolicy: %v", err)
	}

	proxy, err := newSandboxProxy(proxyConfig{
		SandboxID: "sb-live-revoke",
		Policy:    initialPolicy,
		Secrets: []runtimeSecret{
			{
				ID:           "sec-live",
				Name:         "live",
				Placeholder:  placeholder,
				Value:        realSecret,
				AllowedHosts: []string{"api.example.com"},
				HeaderNames:  []string{"Authorization"},
			},
		},
		Resolver: resolver,
		Audit:    NewMemoryAuditSink(),
		UpstreamTLSConfig: &tls.Config{
			RootCAs:    roots,
			ServerName: "127.0.0.1",
			MinVersion: tls.VersionTLS12,
		},
	})
	if err != nil {
		t.Fatalf("newSandboxProxy: %v", err)
	}
	defer proxy.Close()

	rawConn, err := net.DialTimeout("tcp", proxy.Addr(), 3*time.Second)
	if err != nil {
		t.Fatalf("dial proxy: %v", err)
	}
	defer rawConn.Close()

	_, _ = io.WriteString(rawConn, "CONNECT api.example.com:"+portStr+" HTTP/1.1\r\nHost: api.example.com:"+portStr+"\r\n\r\n")
	br := bufio.NewReader(rawConn)
	resp, err := http.ReadResponse(br, &http.Request{Method: http.MethodConnect})
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("CONNECT failed: resp=%+v err=%v", resp, err)
	}

	caPool := x509.NewCertPool()
	caPool.AppendCertsFromPEM(proxy.CACertPEM())
	tlsConn := tls.Client(rawConn, &tls.Config{
		RootCAs:    caPool,
		ServerName: "api.example.com",
	})
	if err := tlsConn.Handshake(); err != nil {
		t.Fatalf("client TLS handshake: %v", err)
	}
	defer tlsConn.Close()

	_, _ = io.WriteString(tlsConn, "GET /step1 HTTP/1.1\r\nHost: api.example.com:"+portStr+"\r\nAuthorization: Bearer "+placeholder+"\r\n\r\n")
	tlsBR := bufio.NewReader(tlsConn)
	r1, err := http.ReadResponse(tlsBR, &http.Request{Method: http.MethodGet})
	if err != nil || r1.StatusCode != http.StatusOK {
		t.Fatalf("first MITM request failed: resp=%+v err=%v", r1, err)
	}
	_, _ = io.ReadAll(r1.Body)
	_ = r1.Body.Close()
	if got := gotAuth.Load(); got != "Bearer "+realSecret {
		t.Fatalf("expected injected secret, got %q", got)
	}

	denyAll, _ := CompilePolicy(DefaultPolicy())
	proxy.updateSnapshot(denyAll, nil, true)

	_ = tlsConn.SetReadDeadline(time.Now().Add(2 * time.Second))
	buf := make([]byte, 16)
	if _, err := tlsConn.Read(buf); err == nil {
		t.Fatalf("expected active tunnel to be closed immediately on revocation")
	}

	rawConn2, err := net.DialTimeout("tcp", proxy.Addr(), 3*time.Second)
	if err != nil {
		t.Fatalf("dial proxy 2: %v", err)
	}
	defer rawConn2.Close()
	_, _ = io.WriteString(rawConn2, "CONNECT api.example.com:"+portStr+" HTTP/1.1\r\nHost: api.example.com:"+portStr+"\r\n\r\n")
	resp2, err := http.ReadResponse(bufio.NewReader(rawConn2), &http.Request{Method: http.MethodConnect})
	if err != nil {
		t.Fatalf("read second CONNECT response: %v", err)
	}
	_ = resp2.Body.Close()
	if resp2.StatusCode != http.StatusForbidden {
		t.Fatalf("post-revocation CONNECT status = %d, want 403", resp2.StatusCode)
	}
}

func TestProxyMaxConcurrentTunnelsLimit(t *testing.T) {
	pol, err := CompilePolicy(Policy{
		DefaultAction:   ActionAllow,
		AllowedPorts:    []int{443},
		AllowPrivateIPs: true,
	})
	if err != nil {
		t.Fatalf("CompilePolicy: %v", err)
	}
	audit := NewMemoryAuditSink()
	proxy, err := newSandboxProxy(proxyConfig{
		SandboxID:            "sb-limit",
		Policy:               pol,
		Audit:                audit,
		MaxConcurrentTunnels: 2,
		ConnectPeekTimeout:   2 * time.Second,
	})
	if err != nil {
		t.Fatalf("newSandboxProxy: %v", err)
	}
	defer proxy.Close()

	openHeldTunnel := func() net.Conn {
		c, err := net.DialTimeout("tcp", proxy.Addr(), 2*time.Second)
		if err != nil {
			t.Fatalf("dial proxy: %v", err)
		}
		_, _ = io.WriteString(c, "CONNECT example.com:443 HTTP/1.1\r\nHost: example.com:443\r\n\r\n")
		resp, err := http.ReadResponse(bufio.NewReader(c), &http.Request{Method: http.MethodConnect})
		if err != nil || resp.StatusCode != http.StatusOK {
			t.Fatalf("CONNECT held tunnel failed: resp=%+v err=%v", resp, err)
		}
		return c
	}

	c1 := openHeldTunnel()
	defer c1.Close()
	c2 := openHeldTunnel()
	defer c2.Close()

	c3, err := net.DialTimeout("tcp", proxy.Addr(), 2*time.Second)
	if err != nil {
		t.Fatalf("dial proxy 3: %v", err)
	}
	defer c3.Close()
	_, _ = io.WriteString(c3, "CONNECT example.com:443 HTTP/1.1\r\nHost: example.com:443\r\n\r\n")
	resp3, err := http.ReadResponse(bufio.NewReader(c3), &http.Request{Method: http.MethodConnect})
	if err != nil {
		t.Fatalf("read 3rd CONNECT response: %v", err)
	}
	_ = resp3.Body.Close()
	if resp3.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("3rd concurrent CONNECT status = %d, want 429", resp3.StatusCode)
	}
}

func TestSubnetAllocator24BitMAC(t *testing.T) {
	alloc, err := NewSubnetAllocator("10.0.0.0/8")
	if err != nil {
		t.Fatalf("NewSubnetAllocator: %v", err)
	}

	const targetSlot = 0x010203
	for i := 0; i < targetSlot; i++ {
		alloc.used[i] = "reserved"
	}
	slot, netAlloc, err := alloc.Allocate("sb-high-slot")
	if err != nil {
		t.Fatalf("Allocate: %v", err)
	}
	if slot != targetSlot {
		t.Fatalf("slot = 0x%x, want 0x%x", slot, targetSlot)
	}
	if netAlloc.GuestMAC != "02:42:0a:01:02:03" {
		t.Fatalf("GuestMAC = %q, want 02:42:0a:01:02:03", netAlloc.GuestMAC)
	}
}

func TestHandleHTTPHostMismatchAndCopyResponseHeaders(t *testing.T) {
	pol, err := CompilePolicy(Policy{
		DefaultAction:   ActionAllow,
		AllowedPorts:    []int{80},
		AllowPrivateIPs: true,
	})
	if err != nil {
		t.Fatalf("CompilePolicy: %v", err)
	}
	audit := NewMemoryAuditSink()
	proxy, err := newSandboxProxy(proxyConfig{
		SandboxID: "sb-host-check",
		Policy:    pol,
		Audit:     audit,
	})
	if err != nil {
		t.Fatalf("newSandboxProxy: %v", err)
	}
	defer proxy.Close()

	req := httptest.NewRequest(http.MethodGet, "http://allowed.example.com/path", nil)
	req.Host = "evil.example.com"
	rec := httptest.NewRecorder()
	proxy.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("ServeHTTP host mismatch status = %d, want 400", rec.Code)
	}
	events := audit.Events()
	if len(events) != 1 || events[0].Reason != "host_mismatch" {
		t.Fatalf("expected host_mismatch audit event, got %+v", events)
	}

	src := http.Header{
		"Content-Type":      {"application/json"},
		"Connection":        {"X-Custom-Hop, Keep-Alive"},
		"X-Custom-Hop":      {"secret-hop"},
		"Keep-Alive":        {"timeout=5"},
		"Transfer-Encoding": {"chunked"},
		"Upgrade":           {"websocket"},
		"X-Safe":            {"ok"},
	}
	dst := make(http.Header)
	copyResponseHeaders(dst, src)
	if dst.Get("Content-Type") != "application/json" || dst.Get("X-Safe") != "ok" {
		t.Fatalf("end-to-end headers missing: %+v", dst)
	}
	for _, stripped := range []string{"Connection", "X-Custom-Hop", "Keep-Alive", "Transfer-Encoding", "Upgrade"} {
		if dst.Get(stripped) != "" {
			t.Fatalf("hop-by-hop header %q was not stripped: %+v", stripped, dst)
		}
	}
}

type atomicString struct {
	mu sync.Mutex
	v  string
}

func (a *atomicString) Store(s string) {
	a.mu.Lock()
	a.v = s
	a.mu.Unlock()
}

func (a *atomicString) Load() string {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.v
}
