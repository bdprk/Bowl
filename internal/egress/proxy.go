package egress

import (
	"bufio"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/textproto"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

type proxyConfig struct {
	SandboxID         string
	PolicyID          PolicyID
	Policy            *CompiledPolicy
	Secrets           []runtimeSecret
	ListenAddr        string
	Dialer            *SafeDialer
	CA                *EphemeralCA
	Audit             AuditSink
	UpstreamTLSConfig *tls.Config
}

type sandboxProxy struct {
	sandboxID         string
	policyID          PolicyID
	policy            *CompiledPolicy
	secrets           []runtimeSecret
	secretValues      []string
	dialer            *SafeDialer
	ca                *EphemeralCA
	audit             AuditSink
	upstreamTLSConfig *tls.Config

	listener    net.Listener
	server      *http.Server
	closeMu     sync.Mutex
	closed      bool
	activeConns map[net.Conn]struct{}
	wg          sync.WaitGroup
}

func newSandboxProxy(cfg proxyConfig) (*sandboxProxy, error) {
	if cfg.Policy == nil {
		return nil, fmt.Errorf("%w: compiled policy is required", ErrInvalidInput)
	}
	if cfg.Dialer == nil {
		return nil, fmt.Errorf("%w: dialer is required", ErrInvalidInput)
	}
	listenAddr := cfg.ListenAddr
	if listenAddr == "" {
		listenAddr = "127.0.0.1:0"
	}

	ca := cfg.CA
	if ca == nil && len(cfg.Secrets) > 0 {
		var err error
		ca, err = NewEphemeralCA()
		if err != nil {
			return nil, err
		}
	}

	ln, err := net.Listen("tcp", listenAddr)
	if err != nil {
		return nil, fmt.Errorf("egress: listen proxy on %s: %w", listenAddr, err)
	}

	secretVals := make([]string, 0, len(cfg.Secrets))
	for _, s := range cfg.Secrets {
		if s.Value != "" {
			secretVals = append(secretVals, s.Value)
		}
	}

	p := &sandboxProxy{
		sandboxID:         cfg.SandboxID,
		policyID:          cfg.PolicyID,
		policy:            cfg.Policy,
		secrets:           cfg.Secrets,
		secretValues:      secretVals,
		dialer:            cfg.Dialer,
		ca:                ca,
		audit:             cfg.Audit,
		upstreamTLSConfig: cfg.UpstreamTLSConfig,
		listener:          ln,
		activeConns:       make(map[net.Conn]struct{}),
	}
	p.server = &http.Server{
		Handler:           p,
		ReadHeaderTimeout: 30 * time.Second,
	}

	p.wg.Add(1)
	go func() {
		defer p.wg.Done()
		_ = p.server.Serve(ln)
	}()

	return p, nil
}

func (p *sandboxProxy) trackTunnel(c1, c2 net.Conn) bool {
	p.closeMu.Lock()
	defer p.closeMu.Unlock()
	if p.closed {
		return false
	}
	p.activeConns[c1] = struct{}{}
	p.activeConns[c2] = struct{}{}
	p.wg.Add(1)
	return true
}

func (p *sandboxProxy) untrackTunnel(c1, c2 net.Conn) {
	p.closeMu.Lock()
	delete(p.activeConns, c1)
	delete(p.activeConns, c2)
	p.closeMu.Unlock()
	p.wg.Done()
}

func (p *sandboxProxy) Addr() string {
	return p.listener.Addr().String()
}

func (p *sandboxProxy) URL() string {
	return "http://" + p.Addr()
}

func (p *sandboxProxy) CACertPEM() []byte {
	if p.ca == nil {
		return nil
	}
	return p.ca.CertPEM()
}

func (p *sandboxProxy) Close() error {
	p.closeMu.Lock()
	if p.closed {
		p.closeMu.Unlock()
		return nil
	}
	p.closed = true
	conns := make([]net.Conn, 0, len(p.activeConns))
	for c := range p.activeConns {
		conns = append(conns, c)
	}
	clear(p.activeConns)
	p.closeMu.Unlock()

	for _, c := range conns {
		_ = c.Close()
	}

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	err := p.server.Shutdown(ctx)
	if err != nil {
		_ = p.server.Close()
	}
	p.wg.Wait()
	return err
}

func (p *sandboxProxy) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodConnect {
		p.handleConnect(w, r)
		return
	}
	p.handleHTTP(w, r)
}

func (p *sandboxProxy) handleHTTP(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	host, port, err := parseTargetHostPort(r.URL.Host, r.Host, 80)
	if err != nil {
		http.Error(w, "bad proxy target", http.StatusBadRequest)
		return
	}

	conn, resolvedIP, reason, err := p.dialer.DialHostPort(r.Context(), "tcp", host, port)
	if err != nil {
		status := http.StatusBadGateway
		decision := ActionAllow
		if isPolicyDenyError(err) {
			status = http.StatusForbidden
			decision = ActionDeny
		}
		p.recordAudit(r.Context(), AuditEvent{
			SandboxID:  p.sandboxID,
			PolicyID:   p.policyID,
			Protocol:   "http",
			Method:     r.Method,
			Host:       NormalizeHost(host),
			Port:       port,
			ResolvedIP: addrString(resolvedIP),
			Path:       r.URL.Path,
			Decision:   decision,
			Reason:     reason,
			StatusCode: status,
			DurationMs: time.Since(start).Milliseconds(),
			CreatedAt:  start.UTC(),
		})
		http.Error(w, err.Error(), status)
		return
	}

	outReq := r.Clone(r.Context())
	outReq.RequestURI = ""
	if outReq.URL.Scheme == "" {
		outReq.URL.Scheme = "http"
	}
	if outReq.URL.Host == "" {
		outReq.URL.Host = r.Host
	}
	stripHopByHopHeaders(outReq.Header)
	injectedIDs := p.injectSecrets(host, outReq.Header)

	var dialOnce sync.Once
	tr := &http.Transport{
		DisableKeepAlives: true,
		DialContext: func(_ context.Context, _, _ string) (net.Conn, error) {
			var c net.Conn
			dialOnce.Do(func() {
				c = conn
			})
			if c == nil {
				return nil, errors.New("egress: connection already consumed")
			}
			return c, nil
		},
	}
	defer tr.CloseIdleConnections()

	var reqBytes atomic.Int64
	if outReq.Body != nil {
		outReq.Body = &countingReadCloser{rc: outReq.Body, count: &reqBytes}
	}

	resp, err := tr.RoundTrip(outReq)
	if err != nil {
		_ = conn.Close()
		p.recordAudit(r.Context(), AuditEvent{
			SandboxID:      p.sandboxID,
			PolicyID:       p.policyID,
			Protocol:       "http",
			Method:         r.Method,
			Host:           NormalizeHost(host),
			Port:           port,
			ResolvedIP:     addrString(resolvedIP),
			Path:           r.URL.Path,
			Decision:       ActionAllow,
			Reason:         "upstream_error",
			StatusCode:     http.StatusBadGateway,
			SecretInjected: len(injectedIDs) > 0,
			SecretIDs:      injectedIDs,
			BytesSent:      reqBytes.Load(),
			DurationMs:     time.Since(start).Milliseconds(),
			CreatedAt:      start.UTC(),
		})
		http.Error(w, "upstream error", http.StatusBadGateway)
		return
	}
	defer resp.Body.Close()

	copyResponseHeaders(w.Header(), resp.Header)
	w.WriteHeader(resp.StatusCode)
	respBytes, _ := io.Copy(w, resp.Body)

	p.recordAudit(r.Context(), AuditEvent{
		SandboxID:      p.sandboxID,
		PolicyID:       p.policyID,
		Protocol:       "http",
		Method:         r.Method,
		Host:           NormalizeHost(host),
		Port:           port,
		ResolvedIP:     addrString(resolvedIP),
		Path:           r.URL.Path,
		Decision:       ActionAllow,
		Reason:         reason,
		StatusCode:     resp.StatusCode,
		SecretInjected: len(injectedIDs) > 0,
		SecretIDs:      injectedIDs,
		BytesSent:      reqBytes.Load(),
		BytesReceived:  respBytes,
		DurationMs:     time.Since(start).Milliseconds(),
		CreatedAt:      start.UTC(),
	})
}

func (p *sandboxProxy) handleConnect(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	host, port, err := parseTargetHostPort(r.Host, r.URL.Host, 443)
	if err != nil {
		http.Error(w, "bad CONNECT target", http.StatusBadRequest)
		return
	}

	upstreamConn, resolvedIP, reason, err := p.dialer.DialHostPort(r.Context(), "tcp", host, port)
	if err != nil {
		status := http.StatusBadGateway
		decision := ActionAllow
		if isPolicyDenyError(err) {
			status = http.StatusForbidden
			decision = ActionDeny
		}
		p.recordAudit(r.Context(), AuditEvent{
			SandboxID:  p.sandboxID,
			PolicyID:   p.policyID,
			Protocol:   "connect",
			Method:     http.MethodConnect,
			Host:       NormalizeHost(host),
			Port:       port,
			ResolvedIP: addrString(resolvedIP),
			Decision:   decision,
			Reason:     reason,
			StatusCode: status,
			DurationMs: time.Since(start).Milliseconds(),
			CreatedAt:  start.UTC(),
		})
		http.Error(w, err.Error(), status)
		return
	}

	hijacker, ok := w.(http.Hijacker)
	if !ok {
		_ = upstreamConn.Close()
		http.Error(w, "hijacking not supported", http.StatusInternalServerError)
		return
	}
	clientConn, clientBuf, err := hijacker.Hijack()
	if err != nil {
		_ = upstreamConn.Close()
		return
	}

	if !p.trackTunnel(clientConn, upstreamConn) {
		_ = clientConn.Close()
		_ = upstreamConn.Close()
		return
	}
	defer p.untrackTunnel(clientConn, upstreamConn)

	if _, err := io.WriteString(clientConn, "HTTP/1.1 200 Connection Established\r\n\r\n"); err != nil {
		_ = clientConn.Close()
		_ = upstreamConn.Close()
		return
	}

	matchedSecrets := p.secretsForHost(host)
	if len(matchedSecrets) > 0 && p.ca != nil {
		p.serveMITM(r.Context(), clientConn, clientBuf, upstreamConn, host, port, addrString(resolvedIP), reason)
		return
	}

	p.serveTunnel(r.Context(), start, clientConn, clientBuf, upstreamConn, host, port, addrString(resolvedIP), reason)
}

func (p *sandboxProxy) serveTunnel(
	ctx context.Context,
	start time.Time,
	clientConn net.Conn,
	clientBuf *bufio.ReadWriter,
	upstreamConn net.Conn,
	host string,
	port int,
	resolvedIP string,
	reason string,
) {
	defer clientConn.Close()
	defer upstreamConn.Close()

	var clientReader io.Reader = clientConn
	if clientBuf != nil && clientBuf.Reader.Buffered() > 0 {
		clientReader = io.MultiReader(clientBuf.Reader, clientConn)
	}

	var sent, received int64
	var wg sync.WaitGroup
	wg.Add(2)

	go func() {
		defer wg.Done()
		n, _ := io.Copy(upstreamConn, clientReader)
		atomic.StoreInt64(&sent, n)
		closeWrite(upstreamConn)
	}()

	go func() {
		defer wg.Done()
		n, _ := io.Copy(clientConn, upstreamConn)
		atomic.StoreInt64(&received, n)
		closeWrite(clientConn)
	}()

	wg.Wait()

	p.recordAudit(ctx, AuditEvent{
		SandboxID:     p.sandboxID,
		PolicyID:      p.policyID,
		Protocol:      "connect",
		Method:        http.MethodConnect,
		Host:          NormalizeHost(host),
		Port:          port,
		ResolvedIP:    resolvedIP,
		Decision:      ActionAllow,
		Reason:        reason,
		StatusCode:    http.StatusOK,
		BytesSent:     atomic.LoadInt64(&sent),
		BytesReceived: atomic.LoadInt64(&received),
		DurationMs:    time.Since(start).Milliseconds(),
		CreatedAt:     start.UTC(),
	})
}

func (p *sandboxProxy) serveMITM(
	ctx context.Context,
	clientConn net.Conn,
	clientBuf *bufio.ReadWriter,
	upstreamConn net.Conn,
	host string,
	port int,
	resolvedIP string,
	reason string,
) {
	defer clientConn.Close()
	defer upstreamConn.Close()

	wrappedClient := clientConn
	if clientBuf != nil && clientBuf.Reader.Buffered() > 0 {
		wrappedClient = &bufferedConn{Conn: clientConn, reader: io.MultiReader(clientBuf.Reader, clientConn)}
	}

	tlsClient := tls.Server(wrappedClient, p.ca.TLSConfigForHost(host))
	if err := tlsClient.HandshakeContext(ctx); err != nil {
		p.recordAudit(ctx, AuditEvent{
			SandboxID:  p.sandboxID,
			PolicyID:   p.policyID,
			Protocol:   "https_mitm",
			Method:     http.MethodConnect,
			Host:       NormalizeHost(host),
			Port:       port,
			ResolvedIP: resolvedIP,
			Decision:   ActionAllow,
			Reason:     "client_tls_handshake_failed",
			StatusCode: http.StatusBadGateway,
			CreatedAt:  time.Now().UTC(),
		})
		return
	}
	defer tlsClient.Close()

	upstreamTLS := p.upstreamTLSForHost(host)
	tlsUpstream := tls.Client(upstreamConn, upstreamTLS)
	if err := tlsUpstream.HandshakeContext(ctx); err != nil {
		p.recordAudit(ctx, AuditEvent{
			SandboxID:  p.sandboxID,
			PolicyID:   p.policyID,
			Protocol:   "https_mitm",
			Method:     http.MethodConnect,
			Host:       NormalizeHost(host),
			Port:       port,
			ResolvedIP: resolvedIP,
			Decision:   ActionAllow,
			Reason:     "upstream_tls_handshake_failed",
			StatusCode: http.StatusBadGateway,
			CreatedAt:  time.Now().UTC(),
		})
		return
	}
	defer tlsUpstream.Close()

	clientReader := bufio.NewReader(tlsClient)
	upstreamReader := bufio.NewReader(tlsUpstream)

	for {
		reqStart := time.Now()
		req, err := http.ReadRequest(clientReader)
		if err != nil {
			return
		}
		if req.Host == "" {
			req.Host = net.JoinHostPort(host, strconv.Itoa(port))
		}
		req.RequestURI = ""
		stripHopByHopHeaders(req.Header)
		injectedIDs := p.injectSecrets(host, req.Header)

		var reqBytes atomic.Int64
		if req.Body != nil {
			req.Body = &countingReadCloser{rc: req.Body, count: &reqBytes}
		}

		if err := req.Write(tlsUpstream); err != nil {
			p.recordAudit(ctx, AuditEvent{
				SandboxID:      p.sandboxID,
				PolicyID:       p.policyID,
				Protocol:       "https_mitm",
				Method:         req.Method,
				Host:           NormalizeHost(host),
				Port:           port,
				ResolvedIP:     resolvedIP,
				Path:           req.URL.Path,
				Decision:       ActionAllow,
				Reason:         "upstream_write_failed",
				StatusCode:     http.StatusBadGateway,
				SecretInjected: len(injectedIDs) > 0,
				SecretIDs:      injectedIDs,
				BytesSent:      reqBytes.Load(),
				DurationMs:     time.Since(reqStart).Milliseconds(),
				CreatedAt:      reqStart.UTC(),
			})
			return
		}

		resp, err := http.ReadResponse(upstreamReader, req)
		if err != nil {
			p.recordAudit(ctx, AuditEvent{
				SandboxID:      p.sandboxID,
				PolicyID:       p.policyID,
				Protocol:       "https_mitm",
				Method:         req.Method,
				Host:           NormalizeHost(host),
				Port:           port,
				ResolvedIP:     resolvedIP,
				Path:           req.URL.Path,
				Decision:       ActionAllow,
				Reason:         "upstream_read_failed",
				StatusCode:     http.StatusBadGateway,
				SecretInjected: len(injectedIDs) > 0,
				SecretIDs:      injectedIDs,
				BytesSent:      reqBytes.Load(),
				DurationMs:     time.Since(reqStart).Milliseconds(),
				CreatedAt:      reqStart.UTC(),
			})
			return
		}

		var respBytes atomic.Int64
		if resp.Body != nil {
			resp.Body = &countingReadCloser{rc: resp.Body, count: &respBytes}
		}
		writeErr := resp.Write(tlsClient)
		_ = resp.Body.Close()

		p.recordAudit(ctx, AuditEvent{
			SandboxID:      p.sandboxID,
			PolicyID:       p.policyID,
			Protocol:       "https_mitm",
			Method:         req.Method,
			Host:           NormalizeHost(host),
			Port:           port,
			ResolvedIP:     resolvedIP,
			Path:           req.URL.Path,
			Decision:       ActionAllow,
			Reason:         reason,
			StatusCode:     resp.StatusCode,
			SecretInjected: len(injectedIDs) > 0,
			SecretIDs:      injectedIDs,
			BytesSent:      reqBytes.Load(),
			BytesReceived:  respBytes.Load(),
			DurationMs:     time.Since(reqStart).Milliseconds(),
			CreatedAt:      reqStart.UTC(),
		})

		if writeErr != nil || req.Close || resp.Close {
			return
		}
	}
}

func (p *sandboxProxy) upstreamTLSForHost(host string) *tls.Config {
	var cfg *tls.Config
	if p.upstreamTLSConfig != nil {
		cfg = p.upstreamTLSConfig.Clone()
	} else {
		cfg = &tls.Config{MinVersion: tls.VersionTLS12}
	}
	if cfg.ServerName == "" {
		cfg.ServerName = NormalizeHost(host)
	}
	return cfg
}

func (p *sandboxProxy) secretsForHost(host string) []runtimeSecret {
	if len(p.secrets) == 0 {
		return nil
	}
	norm := NormalizeHost(host)
	var matched []runtimeSecret
	for _, s := range p.secrets {
		if matchAnyPattern(s.AllowedHosts, norm) {
			matched = append(matched, s)
		}
	}
	return matched
}

func (p *sandboxProxy) injectSecrets(host string, headers http.Header) []SecretID {
	matched := p.secretsForHost(host)
	if len(matched) == 0 {
		return nil
	}
	var injected []SecretID
	for _, sec := range matched {
		if sec.Placeholder == "" {
			continue
		}
		didInject := false
		if len(sec.HeaderNames) == 0 {
			for k, vals := range headers {
				for i, v := range vals {
					if strings.Contains(v, sec.Placeholder) {
						vals[i] = strings.ReplaceAll(v, sec.Placeholder, sec.Value)
						didInject = true
					}
				}
				headers[k] = vals
			}
		} else {
			for _, name := range sec.HeaderNames {
				canon := textproto.CanonicalMIMEHeaderKey(name)
				vals := headers.Values(canon)
				if len(vals) == 0 {
					continue
				}
				changed := false
				updated := make([]string, len(vals))
				for i, v := range vals {
					if strings.Contains(v, sec.Placeholder) {
						updated[i] = strings.ReplaceAll(v, sec.Placeholder, sec.Value)
						changed = true
						didInject = true
					} else {
						updated[i] = v
					}
				}
				if changed {
					headers[canon] = updated
				}
			}
		}
		if didInject {
			injected = append(injected, sec.ID)
		}
	}
	return injected
}

func (p *sandboxProxy) recordAudit(ctx context.Context, ev AuditEvent) {
	if p.audit == nil {
		return
	}
	redacted := RedactAuditEvent(ev, p.secretValues)
	auditCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	_ = p.audit.Record(auditCtx, redacted)
}

func parseTargetHostPort(primary, fallback string, defaultPort int) (string, int, error) {
	raw := strings.TrimSpace(primary)
	if raw == "" {
		raw = strings.TrimSpace(fallback)
	}
	if raw == "" {
		return "", 0, fmt.Errorf("%w: empty target host", ErrInvalidInput)
	}
	if host, portStr, err := net.SplitHostPort(raw); err == nil {
		port, err := strconv.Atoi(portStr)
		if err != nil || port < 1 || port > 65535 {
			return "", 0, fmt.Errorf("%w: invalid port %q", ErrInvalidInput, portStr)
		}
		return host, port, nil
	}
	return raw, defaultPort, nil
}

func stripHopByHopHeaders(h http.Header) {
	if connHdr := h.Get("Connection"); connHdr != "" {
		for _, field := range strings.Split(connHdr, ",") {
			if f := strings.TrimSpace(field); f != "" {
				h.Del(f)
			}
		}
	}
	for _, k := range []string{
		"Connection",
		"Proxy-Connection",
		"Keep-Alive",
		"Proxy-Authenticate",
		"Proxy-Authorization",
		"Te",
		"Trailers",
		"Transfer-Encoding",
		"Upgrade",
	} {
		h.Del(k)
	}
}

func copyResponseHeaders(dst, src http.Header) {
	for k, vals := range src {
		for _, v := range vals {
			dst.Add(k, v)
		}
	}
}

func closeWrite(c net.Conn) {
	if cw, ok := c.(interface{ CloseWrite() error }); ok {
		_ = cw.CloseWrite()
	}
}

func addrString(addr interface{ IsValid() bool; String() string }) string {
	if !addr.IsValid() {
		return ""
	}
	return addr.String()
}

type countingReadCloser struct {
	rc    io.ReadCloser
	count *atomic.Int64
}

func (c *countingReadCloser) Read(p []byte) (int, error) {
	n, err := c.rc.Read(p)
	if n > 0 {
		c.count.Add(int64(n))
	}
	return n, err
}

func (c *countingReadCloser) Close() error {
	return c.rc.Close()
}

type bufferedConn struct {
	net.Conn
	reader io.Reader
}

func (b *bufferedConn) Read(p []byte) (int, error) {
	return b.reader.Read(p)
}
