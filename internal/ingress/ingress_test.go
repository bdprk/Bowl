package ingress

import (
	"bufio"
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

const testSandboxDomain = "sandbox.example.com"

func testSecret(seed byte) []byte {
	b := make([]byte, 32)
	for i := range b {
		b[i] = seed + byte(i)
	}
	return b
}

func startMockGuestHTTP(t *testing.T, handler http.Handler) (string, func()) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen guest: %v", err)
	}
	srv := &http.Server{Handler: handler}
	go func() { _ = srv.Serve(ln) }()
	cleanup := func() {
		_ = srv.Close()
		_ = ln.Close()
	}
	t.Cleanup(cleanup)
	return ln.Addr().String(), cleanup
}

func newStaticDialer(targets map[string]string) GuestDialer {
	return GuestDialerFunc(func(ctx context.Context, sandboxID string, guestPort uint16) (net.Conn, error) {
		key := fmt.Sprintf("%s:%d", sandboxID, guestPort)
		addr, ok := targets[key]
		if !ok {
			return nil, fmt.Errorf("unexpected dial target %s", key)
		}
		var d net.Dialer
		return d.DialContext(ctx, "tcp", addr)
	})
}

func makeWildcardTLSConfig(t *testing.T, dnsNames ...string) (*tls.Config, *x509.CertPool) {
	t.Helper()
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("gen key: %v", err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: dnsNames[0]},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		DNSNames:     dnsNames,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &priv.PublicKey, priv)
	if err != nil {
		t.Fatalf("create cert: %v", err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatalf("parse cert: %v", err)
	}
	pool := x509.NewCertPool()
	pool.AddCert(cert)
	tlsCert := tls.Certificate{
		Certificate: [][]byte{der},
		PrivateKey:  priv,
	}
	return &tls.Config{
		Certificates: []tls.Certificate{tlsCert},
		MinVersion:   tls.VersionTLS12,
	}, pool
}

func TestSubdomainParserAndRouteValidation(t *testing.T) {
	parser, err := NewSubdomainParser(testSandboxDomain)
	if err != nil {
		t.Fatalf("NewSubdomainParser: %v", err)
	}

	validCases := []struct {
		host string
		port uint16
		id   string
	}{
		{"8000-sb1.sandbox.example.com", 8000, "sb1"},
		{"80-a.sandbox.example.com", 80, "a"},
		{"65535-SB-123-ABC.SANDBOX.EXAMPLE.COM:443", 65535, "sb-123-abc"},
		{"3000-550e8400-e29b-41d4-a716-446655440000.sandbox.example.com.", 3000, "550e8400-e29b-41d4-a716-446655440000"},
	}
	for _, tc := range validCases {
		got, err := parser.Parse(tc.host)
		if err != nil {
			t.Errorf("Parse(%q) unexpected error: %v", tc.host, err)
			continue
		}
		if got.Port != tc.port || got.SandboxID != tc.id {
			t.Errorf("Parse(%q) = (%d, %q), want (%d, %q)", tc.host, got.Port, got.SandboxID, tc.port, tc.id)
		}
	}

	if _, err := parser.Parse("5200-sb1.sandbox.example.com"); !errors.Is(err, ErrForbiddenPort) {
		t.Fatalf("expected ErrForbiddenPort for port 5200, got %v", err)
	}

	invalidHosts := []string{
		"",
		"sandbox.example.com",
		"0-sb1.sandbox.example.com",
		"08000-sb1.sandbox.example.com",
		"65536-sb1.sandbox.example.com",
		"99999-sb1.sandbox.example.com",
		"8000--sb1.sandbox.example.com",
		"8000-sb1-.sandbox.example.com",
		"sub.8000-sb1.sandbox.example.com",
		"8000-sb1.evil.sandbox.example.com",
		"8000-sb1..sandbox.example.com",
		"8000-sb1.sandboxxexample.com",
		"8000-sb1.other.com",
		"8000-sb1.sandbox.example.com/path",
		"8000-sb1.sandbox.example.com:abc",
		"8000-" + strings.Repeat("a", 60) + ".sandbox.example.com",
	}
	for _, h := range invalidHosts {
		if _, err := parser.Parse(h); err == nil {
			t.Errorf("Parse(%q) expected error, got nil", h)
		}
	}

	store := NewMemoryRouteStore()
	if err := store.Register(Route{
		SandboxID:    "sb1",
		ExposedPorts: map[uint16]struct{}{5200: {}},
		Public:       true,
	}); !errors.Is(err, ErrForbiddenPort) {
		t.Fatalf("Register port 5200 expected ErrForbiddenPort, got %v", err)
	}
	if err := store.Register(Route{
		SandboxID:    "sb1",
		ExposedPorts: map[uint16]struct{}{8000: {}},
		Public:       false,
		AuthSecret:   []byte("too-short"),
	}); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("Register short secret expected ErrInvalidInput, got %v", err)
	}
	if err := store.Register(Route{
		SandboxID:    "bad.id",
		ExposedPorts: map[uint16]struct{}{8000: {}},
		Public:       true,
	}); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("Register dotted sandboxID expected ErrInvalidInput, got %v", err)
	}
}

func TestIngressSubdomainRoutingAndSNIMismatch(t *testing.T) {
	guestAddr, _ := startMockGuestHTTP(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Seen-Host", r.Host)
		w.Header().Set("X-Seen-XFF", r.Header.Get("X-Forwarded-For"))
		w.Header().Set("X-Seen-XFH", r.Header.Get("X-Forwarded-Host"))
		w.Header().Set("X-Seen-XFP", r.Header.Get("X-Forwarded-Proto"))
		_, _ = w.Write([]byte("hello-guest"))
	}))

	store := NewMemoryRouteStore()
	if err := store.Register(Route{
		SandboxID:    "sb1",
		ExposedPorts: map[uint16]struct{}{8000: {}},
		Public:       true,
	}); err != nil {
		t.Fatalf("Register: %v", err)
	}

	proxy, err := NewProxy(ServerOptions{
		SandboxDomain: testSandboxDomain,
		Store:         store,
		Dialer:        newStaticDialer(map[string]string{"sb1:8000": guestAddr}),
	})
	if err != nil {
		t.Fatalf("NewProxy: %v", err)
	}
	t.Cleanup(proxy.Close)

	req := httptest.NewRequest(http.MethodGet, "http://8000-sb1.sandbox.example.com/", nil)
	rec := httptest.NewRecorder()
	proxy.ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("plaintext request status = %d, want 403", rec.Code)
	}

	tlsCfg, pool := makeWildcardTLSConfig(t, "*.sandbox.example.com", "sandbox.example.com")
	ln, err := tls.Listen("tcp", "127.0.0.1:0", tlsCfg)
	if err != nil {
		t.Fatalf("tls listen: %v", err)
	}
	srv := NewHTTPServer("", proxy, tlsCfg)
	go func() { _ = srv.Serve(ln) }()
	t.Cleanup(func() {
		_ = srv.Close()
		_ = ln.Close()
	})

	doTLS := func(sni, host, path string, headers http.Header) *http.Response {
		t.Helper()
		tr := &http.Transport{
			TLSClientConfig: &tls.Config{
				RootCAs:    pool,
				ServerName: sni,
			},
			DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
				var d net.Dialer
				return d.DialContext(ctx, "tcp", ln.Addr().String())
			},
		}
		defer tr.CloseIdleConnections()
		client := &http.Client{Transport: tr}
		r, err := http.NewRequest(http.MethodGet, "https://"+host+path, nil)
		if err != nil {
			t.Fatalf("new req: %v", err)
		}
		r.Host = host
		for k, vs := range headers {
			for _, v := range vs {
				r.Header.Add(k, v)
			}
		}
		resp, err := client.Do(r)
		if err != nil {
			t.Fatalf("client.Do(sni=%q, host=%q): %v", sni, host, err)
		}
		return resp
	}

	spoof := http.Header{
		"X-Forwarded-For":   {"1.2.3.4, 5.6.7.8"},
		"X-Forwarded-Host":  {"evil.example.com"},
		"X-Forwarded-Proto": {"http"},
	}
	resp := doTLS("8000-sb1.sandbox.example.com", "8000-sb1.sandbox.example.com", "/ok", spoof)
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || string(body) != "hello-guest" {
		t.Fatalf("valid TLS request got %d %q, want 200 hello-guest", resp.StatusCode, body)
	}
	if got := resp.Header.Get("X-Seen-Host"); got != "8000-sb1.sandbox.example.com" {
		t.Fatalf("guest saw Host %q, want validated subdomain", got)
	}
	if xff := resp.Header.Get("X-Seen-XFF"); strings.Contains(xff, "1.2.3.4") || strings.Contains(xff, "5.6.7.8") || xff != "127.0.0.1" {
		t.Fatalf("spoofed X-Forwarded-For leaked: got %q, want 127.0.0.1", xff)
	}
	if xfh := resp.Header.Get("X-Seen-XFH"); xfh != "8000-sb1.sandbox.example.com" {
		t.Fatalf("X-Forwarded-Host = %q, want 8000-sb1.sandbox.example.com", xfh)
	}
	if xfp := resp.Header.Get("X-Seen-XFP"); xfp != "https" {
		t.Fatalf("X-Forwarded-Proto = %q, want https", xfp)
	}

	resp = doTLS("8000-sb1.sandbox.example.com", "8000-sb2.sandbox.example.com", "/", nil)
	resp.Body.Close()
	if resp.StatusCode != http.StatusMisdirectedRequest {
		t.Fatalf("SNI mismatch status = %d, want 421", resp.StatusCode)
	}

	noSNIReq := httptest.NewRequest(http.MethodGet, "https://8000-sb1.sandbox.example.com/", nil)
	noSNIReq.TLS = &tls.ConnectionState{ServerName: ""}
	noSNIRec := httptest.NewRecorder()
	proxy.ServeHTTP(noSNIRec, noSNIReq)
	if noSNIRec.Code != http.StatusMisdirectedRequest {
		t.Fatalf("empty SNI status = %d, want 421", noSNIRec.Code)
	}

	resp = doTLS("5200-sb1.sandbox.example.com", "5200-sb1.sandbox.example.com", "/", nil)
	resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("port 5200 status = %d, want 403", resp.StatusCode)
	}

	resp = doTLS("9000-sb1.sandbox.example.com", "9000-sb1.sandbox.example.com", "/", nil)
	resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("unexposed port status = %d, want 404", resp.StatusCode)
	}

	resp = doTLS("sandbox.example.com", "sandbox.example.com", "/8000/sb1", nil)
	resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("path-based routing status = %d, want 404", resp.StatusCode)
	}
}

func TestIngressDefaultPrivateAuthAndHeaderStrip(t *testing.T) {
	var seenTokenHeader atomic.Value
	var seenCookieHeader atomic.Value

	guestAddr, _ := startMockGuestHTTP(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seenTokenHeader.Store(r.Header.Get(HeaderIngressToken))
		seenCookieHeader.Store(r.Header.Get("Cookie"))
		_, _ = w.Write([]byte("ok:" + r.URL.Path))
	}))

	secret1 := testSecret(0x11)
	secret2 := testSecret(0x22)
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)

	store := NewMemoryRouteStore()
	if err := store.Register(Route{
		SandboxID:    "sb1",
		ExposedPorts: map[uint16]struct{}{8000: {}},

		AuthSecret: secret1,
	}); err != nil {
		t.Fatalf("Register sb1: %v", err)
	}
	if err := store.Register(Route{
		SandboxID:    "sb2",
		ExposedPorts: map[uint16]struct{}{8000: {}},
		AuthSecret:   secret2,
	}); err != nil {
		t.Fatalf("Register sb2: %v", err)
	}

	proxy, err := NewProxy(ServerOptions{
		SandboxDomain:     testSandboxDomain,
		Store:             store,
		Dialer:            newStaticDialer(map[string]string{"sb1:8000": guestAddr}),
		AllowInsecureHTTP: true,
		Now:               func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("NewProxy: %v", err)
	}
	t.Cleanup(proxy.Close)

	req := httptest.NewRequest(http.MethodGet, "http://8000-sb1.sandbox.example.com/secret", nil)
	rec := httptest.NewRecorder()
	proxy.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated status = %d, want 401", rec.Code)
	}

	expiredTok, err := SignToken(secret1, "sb1", now.Add(-time.Second))
	if err != nil {
		t.Fatalf("SignToken expired: %v", err)
	}
	req = httptest.NewRequest(http.MethodGet, "http://8000-sb1.sandbox.example.com/secret", nil)
	req.Header.Set(HeaderIngressToken, expiredTok)
	rec = httptest.NewRecorder()
	proxy.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("expired token status = %d, want 401", rec.Code)
	}

	validTok, err := SignToken(secret1, "sb1", now.Add(10*time.Minute))
	if err != nil {
		t.Fatalf("SignToken valid: %v", err)
	}
	tampered := validTok[:len(validTok)-1] + "0"
	if tampered == validTok {
		tampered = validTok[:len(validTok)-1] + "1"
	}
	req = httptest.NewRequest(http.MethodGet, "http://8000-sb1.sandbox.example.com/secret", nil)
	req.Header.Set(HeaderIngressToken, tampered)
	rec = httptest.NewRecorder()
	proxy.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("tampered token status = %d, want 401", rec.Code)
	}

	crossTok1, _ := SignToken(secret2, "sb2", now.Add(10*time.Minute))
	crossTok2, _ := SignToken(secret1, "sb2", now.Add(10*time.Minute))
	for _, tok := range []string{crossTok1, crossTok2} {
		req = httptest.NewRequest(http.MethodGet, "http://8000-sb1.sandbox.example.com/secret", nil)
		req.Header.Set(HeaderIngressToken, tok)
		rec = httptest.NewRecorder()
		proxy.ServeHTTP(rec, req)
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("cross-sandbox token status = %d, want 401", rec.Code)
		}
	}

	req = httptest.NewRequest(http.MethodGet, "http://8000-sb1.sandbox.example.com/api", nil)
	req.Header.Set(HeaderIngressToken, validTok)
	req.Header.Add("Cookie", "session=guest123==; "+CookieIngressAuth+"="+validTok+"; theme=dark")
	rec = httptest.NewRecorder()
	proxy.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || rec.Body.String() != "ok:/api" {
		t.Fatalf("valid API token got %d %q, want 200 ok:/api", rec.Code, rec.Body.String())
	}
	if got := seenTokenHeader.Load().(string); got != "" {
		t.Fatalf("guest received X-Bowl-Ingress-Token: %q", got)
	}
	if got := seenCookieHeader.Load().(string); got != "session=guest123==; theme=dark" {
		t.Fatalf("guest received Cookie = %q, want %q", got, "session=guest123==; theme=dark")
	}

	exchangeTok, _ := SignToken(secret1, "sb1", now.Add(5*time.Minute))
	req = httptest.NewRequest(http.MethodGet, "http://8000-sb1.sandbox.example.com/_bowl/auth?token="+url.QueryEscape(exchangeTok)+"&next=/app/home?x=1", nil)
	rec = httptest.NewRecorder()
	proxy.ServeHTTP(rec, req)
	if rec.Code != http.StatusSeeOther {
		t.Fatalf("GET /_bowl/auth status = %d, want 303", rec.Code)
	}
	if loc := rec.Header().Get("Location"); loc != "/app/home?x=1" {
		t.Fatalf("GET /_bowl/auth Location = %q, want /app/home?x=1", loc)
	}
	cookies := rec.Result().Cookies()
	if len(cookies) != 1 {
		t.Fatalf("expected 1 Set-Cookie, got %d", len(cookies))
	}
	authCookie := cookies[0]
	if authCookie.Name != CookieIngressAuth ||
		!authCookie.HttpOnly ||
		!authCookie.Secure ||
		authCookie.SameSite != http.SameSiteLaxMode ||
		authCookie.Path != "/" ||
		authCookie.MaxAge <= 0 {
		t.Fatalf("cookie flags not hardened: %+v", authCookie)
	}

	for _, replayTok := range []string{exchangeTok, strings.ToUpper(exchangeTok)} {
		req = httptest.NewRequest(http.MethodGet, "http://8000-sb1.sandbox.example.com/_bowl/auth?token="+url.QueryEscape(replayTok), nil)
		rec = httptest.NewRecorder()
		proxy.ServeHTTP(rec, req)
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("replayed /_bowl/auth token %q status = %d, want 401", replayTok, rec.Code)
		}
	}

	req = httptest.NewRequest(http.MethodGet, "http://8000-sb1.sandbox.example.com/api", nil)
	req.Header.Add(HeaderIngressToken, validTok)
	req.Header.Add(HeaderIngressToken, validTok)
	rec = httptest.NewRecorder()
	proxy.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("duplicate token header status = %d, want 401", rec.Code)
	}
	req = httptest.NewRequest(http.MethodGet, "http://8000-sb1.sandbox.example.com/api", nil)
	req.AddCookie(authCookie)
	req.AddCookie(authCookie)
	rec = httptest.NewRecorder()
	proxy.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("duplicate auth cookie status = %d, want 401", rec.Code)
	}

	req = httptest.NewRequest(http.MethodGet, "http://8000-sb1.sandbox.example.com/dashboard", nil)
	req.AddCookie(authCookie)
	req.AddCookie(&http.Cookie{Name: "app_sid", Value: "xyz"})
	rec = httptest.NewRecorder()
	proxy.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || rec.Body.String() != "ok:/dashboard" {
		t.Fatalf("cookie auth request got %d %q, want 200 ok:/dashboard", rec.Code, rec.Body.String())
	}
	if got := seenCookieHeader.Load().(string); got != "app_sid=xyz" {
		t.Fatalf("guest received Cookie = %q, want app_sid=xyz", got)
	}

	openRedirectPayloads := []string{
		"//evil.com",
		"https://evil.com/phish",
		"/\\evil.com",
		"/_bowl/auth?token=loop",
		"javascript:alert(1)",
	}
	for i, badNext := range openRedirectPayloads {
		tok, _ := SignToken(secret1, "sb1", now.Add(time.Duration(6+i)*time.Minute))
		form := url.Values{"token": {tok}, "next": {badNext}}.Encode()
		req = httptest.NewRequest(http.MethodPost, "http://8000-sb1.sandbox.example.com/_bowl/auth", strings.NewReader(form))
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		rec = httptest.NewRecorder()
		proxy.ServeHTTP(rec, req)
		if rec.Code != http.StatusSeeOther {
			t.Fatalf("POST /_bowl/auth (%q) status = %d, want 303", badNext, rec.Code)
		}
		if loc := rec.Header().Get("Location"); loc != "/" {
			t.Fatalf("open redirect not neutralized for %q: Location = %q, want /", badNext, loc)
		}
	}
}

func TestIngressWebSocketCSWSHProtection(t *testing.T) {

	var seenUpgradeReq atomic.Value
	guestLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen ws guest: %v", err)
	}
	t.Cleanup(func() { _ = guestLn.Close() })

	go func() {
		for {
			conn, err := guestLn.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer c.Close()
				br := bufio.NewReader(c)
				req, err := http.ReadRequest(br)
				if err != nil {
					return
				}
				seenUpgradeReq.Store(req.Header.Clone())
				_, _ = io.WriteString(c, "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n\r\n")
				buf := make([]byte, 64)
				n, err := br.Read(buf)
				if err == nil && n > 0 {
					_, _ = c.Write([]byte("echo:" + string(buf[:n])))
				}
			}(conn)
		}
	}()

	secret := testSecret(0x33)
	store := NewMemoryRouteStore()
	if err := store.Register(Route{
		SandboxID:    "sb1",
		ExposedPorts: map[uint16]struct{}{8080: {}},
		AuthSecret:   secret,
	}); err != nil {
		t.Fatalf("Register: %v", err)
	}

	proxy, err := NewProxy(ServerOptions{
		SandboxDomain:     testSandboxDomain,
		Store:             store,
		Dialer:            newStaticDialer(map[string]string{"sb1:8080": guestLn.Addr().String()}),
		AllowInsecureHTTP: true,
	})
	if err != nil {
		t.Fatalf("NewProxy: %v", err)
	}
	t.Cleanup(proxy.Close)

	tok, err := SignToken(secret, "sb1", time.Now().Add(5*time.Minute))
	if err != nil {
		t.Fatalf("SignToken: %v", err)
	}

	badOrigins := []string{
		"",
		"https://evil.com",
		"http://8080-sb1.sandbox.example.com",
		"https://8080-sb2.sandbox.example.com",
		"https://8080-sb1.sandbox.example.com.evil.com",
	}
	for _, origin := range badOrigins {
		req := httptest.NewRequest(http.MethodGet, "http://8080-sb1.sandbox.example.com/ws", nil)
		req.Header.Set("Connection", "keep-alive, Upgrade")
		req.Header.Set("Upgrade", "websocket")
		if origin != "" {
			req.Header.Set("Origin", origin)
		}
		req.AddCookie(&http.Cookie{Name: CookieIngressAuth, Value: tok})
		rec := httptest.NewRecorder()
		proxy.ServeHTTP(rec, req)
		if rec.Code != http.StatusForbidden {
			t.Fatalf("cookie WS with bad Origin %q got %d, want 403", origin, rec.Code)
		}
	}

	srvLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen proxy: %v", err)
	}
	srv := NewHTTPServer("", proxy, nil)
	go func() { _ = srv.Serve(srvLn) }()
	t.Cleanup(func() {
		_ = srv.Close()
		_ = srvLn.Close()
	})

	doRawWS := func(extraHeaders string) (string, string) {
		t.Helper()
		conn, err := net.DialTimeout("tcp", srvLn.Addr().String(), 3*time.Second)
		if err != nil {
			t.Fatalf("dial proxy: %v", err)
		}
		defer conn.Close()
		_ = conn.SetDeadline(time.Now().Add(3 * time.Second))

		rawReq := "GET /ws HTTP/1.1\r\n" +
			"Host: 8080-sb1.sandbox.example.com\r\n" +
			"Connection: Upgrade\r\n" +
			"Upgrade: websocket\r\n" +
			extraHeaders +
			"\r\n"
		if _, err := io.WriteString(conn, rawReq); err != nil {
			t.Fatalf("write upgrade req: %v", err)
		}
		br := bufio.NewReader(conn)
		statusLine, err := br.ReadString('\n')
		if err != nil {
			t.Fatalf("read status line: %v", err)
		}
		for {
			line, err := br.ReadString('\n')
			if err != nil {
				t.Fatalf("read headers: %v", err)
			}
			if line == "\r\n" {
				break
			}
		}
		if !strings.Contains(statusLine, "101") {
			return statusLine, ""
		}
		if _, err := io.WriteString(conn, "ping"); err != nil {
			t.Fatalf("write payload: %v", err)
		}
		reply := make([]byte, 16)
		n, err := br.Read(reply)
		if err != nil {
			t.Fatalf("read echo: %v", err)
		}
		return statusLine, string(reply[:n])
	}

	status, echoed := doRawWS("Origin: https://8080-sb1.sandbox.example.com\r\nCookie: guest=1; " + CookieIngressAuth + "=" + tok + "\r\n")
	if !strings.Contains(status, "101") || echoed != "echo:ping" {
		t.Fatalf("valid cookie WS upgrade got status=%q echoed=%q", status, echoed)
	}
	hdrs := seenUpgradeReq.Load().(http.Header)
	if hdrs.Get("Cookie") != "guest=1" {
		t.Fatalf("WS upgrade leaked ingress cookie: %q", hdrs.Get("Cookie"))
	}

	status, echoed = doRawWS(HeaderIngressToken + ": " + tok + "\r\n")
	if !strings.Contains(status, "101") || echoed != "echo:ping" {
		t.Fatalf("API-header WS upgrade without Origin got status=%q echoed=%q", status, echoed)
	}
	hdrs = seenUpgradeReq.Load().(http.Header)
	if hdrs.Get(HeaderIngressToken) != "" {
		t.Fatalf("WS upgrade leaked ingress token header: %q", hdrs.Get(HeaderIngressToken))
	}
}

func TestIngressPerSandboxTransportIsolation(t *testing.T) {
	var sb1Dials, sb2Dials atomic.Int32
	guest1Addr, _ := startMockGuestHTTP(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("from-sb1"))
	}))
	guest2Addr, _ := startMockGuestHTTP(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("from-sb2"))
	}))

	dialer := GuestDialerFunc(func(ctx context.Context, sandboxID string, guestPort uint16) (net.Conn, error) {
		var d net.Dialer
		switch sandboxID {
		case "sb1":
			sb1Dials.Add(1)
			return d.DialContext(ctx, "tcp", guest1Addr)
		case "sb2":
			sb2Dials.Add(1)
			return d.DialContext(ctx, "tcp", guest2Addr)
		default:
			return nil, fmt.Errorf("unknown sandbox %s", sandboxID)
		}
	})

	store := NewMemoryRouteStore()
	_ = store.Register(Route{SandboxID: "sb1", ExposedPorts: map[uint16]struct{}{8000: {}}, Public: true})
	_ = store.Register(Route{SandboxID: "sb2", ExposedPorts: map[uint16]struct{}{8000: {}}, Public: true})

	proxy, err := NewProxy(ServerOptions{
		SandboxDomain:     testSandboxDomain,
		Store:             store,
		Dialer:            dialer,
		AllowInsecureHTTP: true,
	})
	if err != nil {
		t.Fatalf("NewProxy: %v", err)
	}
	t.Cleanup(proxy.Close)

	call := func(host string) (int, string) {
		req := httptest.NewRequest(http.MethodGet, "http://"+host+"/", nil)
		rec := httptest.NewRecorder()
		proxy.ServeHTTP(rec, req)
		return rec.Code, rec.Body.String()
	}

	if code, body := call("8000-sb1.sandbox.example.com"); code != 200 || body != "from-sb1" {
		t.Fatalf("sb1 first call = %d %q", code, body)
	}
	if code, body := call("8000-sb2.sandbox.example.com"); code != 200 || body != "from-sb2" {
		t.Fatalf("sb2 first call = %d %q", code, body)
	}
	if sb1Dials.Load() != 1 || sb2Dials.Load() != 1 {
		t.Fatalf("expected 1 dial per sandbox, got sb1=%d sb2=%d", sb1Dials.Load(), sb2Dials.Load())
	}

	proxy.mu.Lock()
	tr1 := proxy.pools["sb1"].transport
	tr2 := proxy.pools["sb2"].transport
	proxy.mu.Unlock()
	if tr1 == nil || tr2 == nil || tr1 == tr2 {
		t.Fatalf("expected distinct http.Transport instances per sandbox")
	}

	if code, body := call("8000-sb1.sandbox.example.com"); code != 200 || body != "from-sb1" {
		t.Fatalf("sb1 second call = %d %q", code, body)
	}
	if sb1Dials.Load() != 1 {
		t.Fatalf("expected sb1 to reuse its own idle conn, dials=%d", sb1Dials.Load())
	}

	store.Unregister("sb1")
	proxy.mu.Lock()
	_, exists := proxy.pools["sb1"]
	proxy.mu.Unlock()
	if exists {
		t.Fatalf("expected sb1 transport pool to be deleted on Unregister")
	}
	if code, _ := call("8000-sb1.sandbox.example.com"); code != http.StatusNotFound {
		t.Fatalf("unregistered sb1 got %d, want 404", code)
	}

	_ = store.Register(Route{SandboxID: "sb1", ExposedPorts: map[uint16]struct{}{8000: {}}, Public: true})
	if code, body := call("8000-sb1.sandbox.example.com"); code != 200 || body != "from-sb1" {
		t.Fatalf("sb1 after re-register = %d %q", code, body)
	}
	if sb1Dials.Load() != 2 {
		t.Fatalf("expected fresh dial after Unregister+Register, got sb1Dials=%d", sb1Dials.Load())
	}
	proxy.mu.Lock()
	tr1New := proxy.pools["sb1"].transport
	proxy.mu.Unlock()
	if tr1New == tr1 {
		t.Fatalf("expected brand new Transport instance after Unregister+Register")
	}

	proxy.UnregisterSandbox("sb2")
	if _, ok := store.Lookup("sb2"); ok {
		t.Fatalf("expected sb2 removed from store")
	}
	proxy.mu.Lock()
	_, exists2 := proxy.pools["sb2"]
	proxy.mu.Unlock()
	if exists2 {
		t.Fatalf("expected sb2 pool removed by UnregisterSandbox")
	}
}

func TestIngressConcurrencyCapAndBandwidthLimit(t *testing.T) {
	started := make(chan struct{}, 2)
	release := make(chan struct{})

	guestAddr, _ := startMockGuestHTTP(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/slow" {
			started <- struct{}{}
			<-release
			_, _ = w.Write([]byte("done"))
			return
		}
		_, _ = w.Write(bytes.Repeat([]byte("A"), 16*1024))
	}))

	store := NewMemoryRouteStore()
	if err := store.Register(Route{
		SandboxID:      "sb1",
		ExposedPorts:   map[uint16]struct{}{8000: {}},
		Public:         true,
		MaxConns:       2,
		MaxBytesPerSec: 32 * 1024,
	}); err != nil {
		t.Fatalf("Register: %v", err)
	}

	proxy, err := NewProxy(ServerOptions{
		SandboxDomain:     testSandboxDomain,
		Store:             store,
		Dialer:            newStaticDialer(map[string]string{"sb1:8000": guestAddr}),
		AllowInsecureHTTP: true,
	})
	if err != nil {
		t.Fatalf("NewProxy: %v", err)
	}
	t.Cleanup(proxy.Close)

	var wg sync.WaitGroup
	codes := make([]int, 2)
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			req := httptest.NewRequest(http.MethodGet, "http://8000-sb1.sandbox.example.com/slow", nil)
			rec := httptest.NewRecorder()
			proxy.ServeHTTP(rec, req)
			codes[idx] = rec.Code
		}(i)
	}
	<-started
	<-started

	req3 := httptest.NewRequest(http.MethodGet, "http://8000-sb1.sandbox.example.com/slow", nil)
	rec3 := httptest.NewRecorder()
	proxy.ServeHTTP(rec3, req3)
	if rec3.Code != http.StatusTooManyRequests {
		close(release)
		wg.Wait()
		t.Fatalf("3rd concurrent request status = %d, want 429", rec3.Code)
	}

	close(release)
	wg.Wait()
	for i, c := range codes {
		if c != http.StatusOK {
			t.Fatalf("in-flight request %d status = %d, want 200", i, c)
		}
	}

	if err := store.Register(Route{
		SandboxID:      "sb-bw",
		ExposedPorts:   map[uint16]struct{}{8000: {}},
		Public:         true,
		MaxBytesPerSec: 8 * 1024,
	}); err != nil {
		t.Fatalf("Register sb-bw: %v", err)
	}
	bwProxy, err := NewProxy(ServerOptions{
		SandboxDomain:     testSandboxDomain,
		Store:             store,
		Dialer:            newStaticDialer(map[string]string{"sb-bw:8000": guestAddr}),
		AllowInsecureHTTP: true,
	})
	if err != nil {
		t.Fatalf("NewProxy bw: %v", err)
	}
	t.Cleanup(bwProxy.Close)

	start := time.Now()
	reqBW := httptest.NewRequest(http.MethodGet, "http://8000-sb-bw.sandbox.example.com/bulk", nil)
	recBW := httptest.NewRecorder()
	bwProxy.ServeHTTP(recBW, reqBW)
	elapsed := time.Since(start)
	if recBW.Code != http.StatusOK || recBW.Body.Len() != 16*1024 {
		t.Fatalf("bandwidth test got %d len=%d", recBW.Code, recBW.Body.Len())
	}
	if elapsed < 500*time.Millisecond {
		t.Fatalf("expected rate-limited transfer of 16KiB at 8KiB/s to take >=500ms, took %v", elapsed)
	}
}

func TestIngressResponseHeaderTimeoutAndMaxHeaderBytes(t *testing.T) {

	slowLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen slow: %v", err)
	}
	t.Cleanup(func() { _ = slowLn.Close() })
	go func() {
		for {
			c, err := slowLn.Accept()
			if err != nil {
				return
			}
			go func(conn net.Conn) {
				defer conn.Close()

				buf := make([]byte, 512)
				_, _ = conn.Read(buf)
				time.Sleep(2 * time.Second)
			}(c)
		}
	}()

	bigHdrLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen bigHdr: %v", err)
	}
	t.Cleanup(func() { _ = bigHdrLn.Close() })
	go func() {
		for {
			c, err := bigHdrLn.Accept()
			if err != nil {
				return
			}
			go func(conn net.Conn) {
				defer conn.Close()
				buf := make([]byte, 512)
				_, _ = conn.Read(buf)

				_, _ = io.WriteString(conn, "HTTP/1.1 200 OK\r\nX-Big: "+strings.Repeat("B", 8192)+"\r\nContent-Length: 2\r\n\r\nok")
			}(c)
		}
	}()

	store := NewMemoryRouteStore()
	_ = store.Register(Route{
		SandboxID:    "sb1",
		ExposedPorts: map[uint16]struct{}{8001: {}, 8002: {}},
		Public:       true,
	})

	proxy, err := NewProxy(ServerOptions{
		SandboxDomain: testSandboxDomain,
		Store:         store,
		Dialer: newStaticDialer(map[string]string{
			"sb1:8001": slowLn.Addr().String(),
			"sb1:8002": bigHdrLn.Addr().String(),
		}),
		AllowInsecureHTTP:      true,
		ResponseHeaderTimeout:  150 * time.Millisecond,
		MaxResponseHeaderBytes: 4 << 10,
	})
	if err != nil {
		t.Fatalf("NewProxy: %v", err)
	}
	t.Cleanup(proxy.Close)

	reqSlow := httptest.NewRequest(http.MethodGet, "http://8001-sb1.sandbox.example.com/", nil)
	recSlow := httptest.NewRecorder()
	proxy.ServeHTTP(recSlow, reqSlow)
	if recSlow.Code != http.StatusGatewayTimeout {
		t.Fatalf("slow header status = %d, want 504", recSlow.Code)
	}

	reqBig := httptest.NewRequest(http.MethodGet, "http://8002-sb1.sandbox.example.com/", nil)
	recBig := httptest.NewRecorder()
	proxy.ServeHTTP(recBig, reqBig)
	if recBig.Code != http.StatusBadGateway {
		t.Fatalf("oversized response header status = %d, want 502", recBig.Code)
	}

	srv := NewHTTPServer(":443", proxy, &tls.Config{})
	if srv.ReadHeaderTimeout != 5*time.Second ||
		srv.IdleTimeout != 60*time.Second ||
		srv.MaxHeaderBytes != 64<<10 ||
		srv.TLSConfig.MinVersion != tls.VersionTLS12 {
		t.Fatalf("NewHTTPServer defaults mismatch: %+v", srv)
	}
}

func TestIngressUnregisterPoolRaceNoLeak(t *testing.T) {
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("ok"))
	}))
	t.Cleanup(backend.Close)

	store := NewMemoryRouteStore()
	route := Route{
		SandboxID:    "sbrace",
		ExposedPorts: map[uint16]struct{}{8080: {}},
		Public:       true,
	}
	if err := store.Register(route); err != nil {
		t.Fatalf("Register: %v", err)
	}

	proxy, err := NewProxy(ServerOptions{
		SandboxDomain:     testSandboxDomain,
		Store:             store,
		Dialer:            newStaticDialer(map[string]string{"sbrace:8080": backend.Listener.Addr().String()}),
		AllowInsecureHTTP: true,
	})
	if err != nil {
		t.Fatalf("NewProxy: %v", err)
	}
	t.Cleanup(proxy.Close)

	store.Unregister("sbrace")
	if pool := proxy.getOrCreatePool(route); pool != nil {
		t.Fatalf("expected nil pool for unregistered sandbox, got %+v", pool)
	}
	proxy.mu.Lock()
	leaked := len(proxy.pools)
	proxy.mu.Unlock()
	if leaked != 0 {
		t.Fatalf("expected 0 pools after unregistered getOrCreatePool, got %d", leaked)
	}

	var wg sync.WaitGroup
	stop := make(chan struct{})
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
					req := httptest.NewRequest(http.MethodGet, "http://8080-sbrace.sandbox.example.com/", nil)
					rec := httptest.NewRecorder()
					proxy.ServeHTTP(rec, req)
				}
			}
		}()
	}

	for i := 0; i < 100; i++ {
		if err := store.Register(route); err != nil {
			t.Fatalf("Register iter %d: %v", i, err)
		}
		store.Unregister("sbrace")
	}
	close(stop)
	wg.Wait()
	store.Unregister("sbrace")

	proxy.mu.Lock()
	remaining := len(proxy.pools)
	proxy.mu.Unlock()
	if remaining != 0 {
		t.Fatalf("expected 0 pools after concurrent ServeHTTP + Unregister, got %d", remaining)
	}
}
