package egress_test

import (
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

	"github.com/starsrc/bowl/internal/egress"
	"github.com/starsrc/bowl/internal/objectstore/pgtest"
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

func TestPolicyEvaluation(t *testing.T) {
	compiled, err := egress.CompilePolicy(egress.Policy{
		DefaultAction:  egress.ActionDeny,
		AllowDomains:   []string{"api.example.com", "*.github.com"},
		DenyDomains:    []string{"evil.github.com", "api.example.com"},
		AllowCIDRs:     []string{"203.0.113.0/24"},
		DenyCIDRs:      []string{"203.0.113.50/32"},
		AllowedPorts:   []int{80, 443},
		DenyPrivateIPs: true,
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
		DefaultAction:  egress.ActionAllow,
		DenyPrivateIPs: true,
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
		DefaultAction:  egress.ActionDeny,
		AllowDomains:   []string{"local.example.com"},
		DenyPrivateIPs: false,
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
	if _, err := net.ParseMAC(net0.GuestMAC); err != nil {
		t.Fatalf("invalid GuestMAC %q: %v", net0.GuestMAC, err)
	}

	if _, _, err := alloc.Allocate("sb-1"); !errors.Is(err, egress.ErrAlreadyAttached) {
		t.Fatalf("duplicate Allocate = %v, want ErrAlreadyAttached", err)
	}

	slot1, net1, err := alloc.Allocate("sb-2")
	if err != nil || slot1 != 1 || net1.HostIP != "10.200.0.5" || net1.GuestIP != "10.200.0.6" {
		t.Fatalf("unexpected slot1 allocation: %d %+v %v", slot1, net1, err)
	}

	alloc.Release("sb-1")
	slotReused, _, err := alloc.Allocate("sb-3")
	if err != nil || slotReused != 0 {
		t.Fatalf("reused slot = (%d, %v), want 0", slotReused, err)
	}

	iso := egress.NewLoopbackIsolator()
	la, err := iso.Setup(context.Background(), "sb-loop")
	if err != nil || la.HostIP != "127.0.0.1" {
		t.Fatalf("LoopbackIsolator.Setup = (%+v, %v)", la, err)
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

func TestProxyHTTPAndHTTPSPassthroughAndMITMSecretInjection(t *testing.T) {
	const realSecret = "sk-live-super-secret-value-9999"
	const placeholder = "BOWL_SECRET_API_KEY"

	var httpGotAuth atomic.Value
	httpUpstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		httpGotAuth.Store(r.Header.Get("Authorization"))
		w.Header().Set("X-Upstream", "plain-http")
		_, _ = w.Write([]byte("http-ok"))
	}))
	defer httpUpstream.Close()

	var httpsSecretGotAuth atomic.Value
	httpsSecretUpstream := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		httpsSecretGotAuth.Store(r.Header.Get("Authorization"))
		w.Header().Set("X-Upstream", "https-secret")
		_, _ = w.Write([]byte("mitm-ok"))
	}))
	defer httpsSecretUpstream.Close()

	httpsPassthroughUpstream := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("passthrough-ok:" + r.Header.Get("Authorization")))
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
		DefaultAction:  egress.ActionDeny,
		AllowDomains:   []string{"secret.example.com", "plain.example.com"},
		DenyDomains:    []string{"denied.example.com"},
		AllowedPorts:   []int{httpPort, httpsSecretPort, httpsPassPort},
		DenyPrivateIPs: false,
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
			Proxy: http.ProxyURL(proxyURL),
		},
	}

	reqAllowedHTTP, _ := http.NewRequest(http.MethodGet, "http://secret.example.com:"+strconv.Itoa(httpPort)+"/v1/data?key=should_strip", nil)
	reqAllowedHTTP.Header.Set("Authorization", "Bearer "+placeholder)
	resp, err := plainClient.Do(reqAllowedHTTP)
	if err != nil {
		t.Fatalf("HTTP allowed request failed: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK || string(body) != "http-ok" {
		t.Fatalf("HTTP allowed response = (%d, %q)", resp.StatusCode, string(body))
	}
	if got := httpGotAuth.Load().(string); got != "Bearer "+realSecret {
		t.Fatalf("HTTP secret injection got %q, want %q", got, "Bearer "+realSecret)
	}

	reqOtherHostHTTP, _ := http.NewRequest(http.MethodGet, "http://plain.example.com:"+strconv.Itoa(httpPort)+"/no-secret", nil)
	reqOtherHostHTTP.Header.Set("Authorization", "Bearer "+placeholder)
	resp, err = plainClient.Do(reqOtherHostHTTP)
	if err != nil {
		t.Fatalf("HTTP other host request failed: %v", err)
	}
	_ = resp.Body.Close()
	if got := httpGotAuth.Load().(string); got != "Bearer "+placeholder {
		t.Fatalf("secret leaked to disallowed host: got %q", got)
	}

	reqDeniedHTTP, _ := http.NewRequest(http.MethodGet, "http://denied.example.com:"+strconv.Itoa(httpPort)+"/blocked", nil)
	resp, err = plainClient.Do(reqDeniedHTTP)
	if err != nil {
		t.Fatalf("HTTP denied request failed: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("denied host status = %d, want 403", resp.StatusCode)
	}

	passthroughPool := x509.NewCertPool()
	passthroughPool.AddCert(httpsPassthroughUpstream.Certificate())
	passthroughClient := &http.Client{
		Transport: &http.Transport{
			Proxy:             http.ProxyURL(proxyURL),
			DisableKeepAlives: true,
			TLSClientConfig: &tls.Config{
				RootCAs:    passthroughPool,
				ServerName: "127.0.0.1",
			},
		},
	}
	reqPass, _ := http.NewRequest(http.MethodGet, "https://plain.example.com:"+strconv.Itoa(httpsPassPort)+"/tunnel", nil)
	reqPass.Header.Set("Authorization", "Bearer "+placeholder)
	resp, err = passthroughClient.Do(reqPass)
	if err != nil {
		t.Fatalf("HTTPS passthrough failed: %v", err)
	}
	body, _ = io.ReadAll(resp.Body)
	peerCert := resp.TLS.PeerCertificates[0]
	_ = resp.Body.Close()
	passthroughClient.CloseIdleConnections()
	if resp.StatusCode != http.StatusOK || string(body) != "passthrough-ok:Bearer "+placeholder {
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
				RootCAs: mitmPool,
			},
		},
	}
	reqMITM, _ := http.NewRequest(http.MethodPost, "https://secret.example.com:"+strconv.Itoa(httpsSecretPort)+"/v1/chat?api_key="+realSecret, strings.NewReader(`{"hi":true}`))
	reqMITM.Header.Set("Authorization", "Bearer "+placeholder)
	resp, err = mitmClient.Do(reqMITM)
	if err != nil {
		t.Fatalf("HTTPS MITM request failed: %v", err)
	}
	body, _ = io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	mitmClient.CloseIdleConnections()
	if resp.StatusCode != http.StatusOK || string(body) != "mitm-ok" {
		t.Fatalf("HTTPS MITM response = (%d, %q)", resp.StatusCode, string(body))
	}
	if got := httpsSecretGotAuth.Load().(string); got != "Bearer "+realSecret {
		t.Fatalf("HTTPS MITM injected header = %q, want %q", got, "Bearer "+realSecret)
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
	if len(events) < 5 {
		t.Fatalf("expected at least 5 audit events, got %d: %+v", len(events), events)
	}

	var sawMITM, sawConnect, sawDeny bool
	for _, ev := range events {
		if strings.Contains(ev.Path, realSecret) || strings.Contains(ev.Reason, realSecret) || strings.Contains(ev.Path, "?") {
			t.Fatalf("audit event leaked secret or query string: %+v", ev)
		}
		if ev.Protocol == "https_mitm" && ev.SecretInjected && slices.Equal(ev.SecretIDs, []egress.SecretID{"sec-api"}) && ev.Path == "/v1/chat" {
			sawMITM = true
		}
		if ev.Protocol == "connect" && !ev.SecretInjected && ev.Host == "plain.example.com" {
			sawConnect = true
		}
		if ev.Decision == egress.ActionDeny && ev.Host == "denied.example.com" {
			sawDeny = true
		}
	}
	if !sawMITM || !sawConnect || !sawDeny {
		t.Fatalf("missing expected audit events: mitm=%v connect=%v deny=%v; events=%+v", sawMITM, sawConnect, sawDeny, events)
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
		DefaultAction:  egress.ActionAllow,
		DenyPrivateIPs: true,
	}
	att, err := mgr.Attach(context.Background(), egress.AttachOptions{
		SandboxID:    "sb-ssrf",
		InlinePolicy: &pol,
	})
	if err != nil {
		t.Fatalf("Attach: %v", err)
	}
	proxyURL, _ := url.Parse(att.ProxyURL)
	client := &http.Client{Transport: &http.Transport{Proxy: http.ProxyURL(proxyURL)}}

	resp, err := client.Get("http://rebind.example.com:" + strconv.Itoa(port) + "/secret-meta")
	if err != nil {
		t.Fatalf("GET via proxy: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("SSRF status = %d, want 403", resp.StatusCode)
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
		Name:           "github-only",
		DefaultAction:  egress.ActionDeny,
		AllowDomains:   []string{"api.github.com"},
		AllowedPorts:   []int{port},
		DenyPrivateIPs: false,
		SecretIDs:      []egress.SecretID{sec.ID},
	})
	if err != nil {
		t.Fatalf("CreatePolicy: %v", err)
	}
	if !slices.Equal(pol.SecretIDs, []egress.SecretID{sec.ID}) {
		t.Fatalf("policy SecretIDs = %v, want [%s]", pol.SecretIDs, sec.ID)
	}

	pol, err = mgr.UpdatePolicy(ctx, pol.ID, egress.UpdatePolicyOptions{
		Name:           "github-only-v2",
		DefaultAction:  egress.ActionDeny,
		AllowDomains:   []string{"api.github.com"},
		AllowedPorts:   []int{port},
		DenyPrivateIPs: false,
	})
	if err != nil || pol.Name != "github-only-v2" {
		t.Fatalf("UpdatePolicy = (%+v, %v)", pol, err)
	}

	wrongKey := randomMasterKey(t)
	wrongMgr, err := egress.NewManager(ctx, egress.ManagerOptions{
		DB:          pool,
		MasterKey:   wrongKey,
		SkipMigrate: true,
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
			Proxy:           http.ProxyURL(proxyURL),
			TLSClientConfig: &tls.Config{RootCAs: caPool},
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

	client.CloseIdleConnections()
	if err := mgr.Detach(ctx, "sb-pg-1"); err != nil {
		t.Fatalf("Detach: %v", err)
	}

	events, err := mgr.ListAuditEvents(ctx, egress.AuditFilter{SandboxID: "sb-pg-1"})
	if err != nil || len(events) != 1 {
		t.Fatalf("ListAuditEvents PG = (%+v, %v)", events, err)
	}
	ev := events[0]
	if ev.PolicyID != pol.ID || !ev.SecretInjected || !slices.Equal(ev.SecretIDs, []egress.SecretID{sec.ID}) || ev.Path != "/user" {
		t.Fatalf("unexpected persisted audit event: %+v", ev)
	}
	if strings.Contains(ev.Path, secretPlaintext) || strings.Contains(ev.Reason, secretPlaintext) {
		t.Fatalf("persisted audit event leaked secret: %+v", ev)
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
