package egress

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/netip"
	"net/textproto"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	defaultMaxHeaderBytes       = 64 << 10
	defaultServerIdleTimeout    = 60 * time.Second
	defaultMaxConcurrentTunnels = 128
	defaultTLSHandshakeTimeout  = 10 * time.Second
	defaultConnectPeekTimeout   = 5 * time.Second
	defaultConnectPeekMaxBytes  = 16 << 10
	defaultTunnelIdleTimeout    = 5 * time.Minute
	defaultMaxTunnelLifetime    = 1 * time.Hour
)

type proxyConfig struct {
	SandboxID            string
	PolicyID             PolicyID
	Policy               *CompiledPolicy
	Secrets              []runtimeSecret
	ListenAddr           string
	Resolver             HostResolver
	DialTimeout          time.Duration
	Dialer               *SafeDialer
	CA                   *EphemeralCA
	Audit                AuditSink
	UpstreamTLSConfig    *tls.Config
	Logger               *slog.Logger
	Stats                *managerStats
	MaxConcurrentTunnels int
	TLSHandshakeTimeout  time.Duration
	ConnectPeekTimeout   time.Duration
	TunnelIdleTimeout    time.Duration
	MaxTunnelLifetime    time.Duration
}

type runtimeSnapshot struct {
	policy       *CompiledPolicy
	dialer       *SafeDialer
	secrets      []runtimeSecret
	secretValues []string
}

func buildRuntimeSnapshot(policy *CompiledPolicy, dialer *SafeDialer, secrets []runtimeSecret) *runtimeSnapshot {
	copiedSecrets := make([]runtimeSecret, len(secrets))
	copy(copiedSecrets, secrets)
	secretVals := make([]string, 0, len(copiedSecrets))
	for _, s := range copiedSecrets {
		if s.Value != "" {
			secretVals = append(secretVals, s.Value)
		}
	}
	return &runtimeSnapshot{
		policy:       policy,
		dialer:       dialer,
		secrets:      copiedSecrets,
		secretValues: secretVals,
	}
}

func (s *runtimeSnapshot) secretsForHost(host string) []runtimeSecret {
	if s == nil || len(s.secrets) == 0 {
		return nil
	}
	norm := NormalizeHost(host)
	var matched []runtimeSecret
	for _, sec := range s.secrets {
		if matchAnyPattern(sec.AllowedHosts, norm) {
			matched = append(matched, sec)
		}
	}
	return matched
}

func (s *runtimeSnapshot) hasSecretID(id SecretID) bool {
	if s == nil {
		return false
	}
	for _, sec := range s.secrets {
		if sec.ID == id {
			return true
		}
	}
	return false
}

func (s *runtimeSnapshot) detectPlaceholders(headers http.Header, allowedHost string) []SecretID {
	if s == nil || len(s.secrets) == 0 {
		return nil
	}
	normHost := NormalizeHost(allowedHost)
	var leaked []SecretID
	for _, sec := range s.secrets {
		if sec.Placeholder == "" {
			continue
		}
		if normHost != "" && matchAnyPattern(sec.AllowedHosts, normHost) {
			continue
		}
		found := false
		for _, vals := range headers {
			for _, v := range vals {
				if strings.Contains(v, sec.Placeholder) {
					found = true
					break
				}
			}
			if found {
				break
			}
		}
		if found {
			leaked = append(leaked, sec.ID)
		}
	}
	return leaked
}

func (s *runtimeSnapshot) injectSecrets(host string, headers http.Header) []SecretID {
	matched := s.secretsForHost(host)
	if len(matched) == 0 {
		return nil
	}
	var injected []SecretID
	for _, sec := range matched {
		if sec.Placeholder == "" || len(sec.HeaderNames) == 0 {
			continue
		}
		didInject := false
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
		if didInject {
			injected = append(injected, sec.ID)
		}
	}
	return injected
}

type sandboxProxy struct {
	sandboxID         string
	policyID          PolicyID
	resolver          HostResolver
	dialTimeout       time.Duration
	ca                *EphemeralCA
	audit             AuditSink
	upstreamTLSConfig *tls.Config
	logger            *slog.Logger
	stats             *managerStats

	snapshot atomic.Pointer[runtimeSnapshot]

	tunnelSem           chan struct{}
	tlsHandshakeTimeout time.Duration
	connectPeekTimeout  time.Duration
	tunnelIdleTimeout   time.Duration
	maxTunnelLifetime   time.Duration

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
	dialer := cfg.Dialer
	if dialer == nil {
		dialer = NewSafeDialer(cfg.Policy, cfg.Resolver, cfg.DialTimeout)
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

	maxTunnels := cfg.MaxConcurrentTunnels
	if maxTunnels <= 0 {
		maxTunnels = defaultMaxConcurrentTunnels
	}
	tlsHandshakeTimeout := cfg.TLSHandshakeTimeout
	if tlsHandshakeTimeout <= 0 {
		tlsHandshakeTimeout = defaultTLSHandshakeTimeout
	}
	peekTimeout := cfg.ConnectPeekTimeout
	if peekTimeout <= 0 {
		peekTimeout = defaultConnectPeekTimeout
	}
	idleTimeout := cfg.TunnelIdleTimeout
	if idleTimeout <= 0 {
		idleTimeout = defaultTunnelIdleTimeout
	}
	maxLifetime := cfg.MaxTunnelLifetime
	if maxLifetime <= 0 {
		maxLifetime = defaultMaxTunnelLifetime
	}

	logger := cfg.Logger
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}

	p := &sandboxProxy{
		sandboxID:           cfg.SandboxID,
		policyID:            cfg.PolicyID,
		resolver:            cfg.Resolver,
		dialTimeout:         cfg.DialTimeout,
		ca:                  ca,
		audit:               cfg.Audit,
		upstreamTLSConfig:   cfg.UpstreamTLSConfig,
		logger:              logger,
		stats:               cfg.Stats,
		tunnelSem:           make(chan struct{}, maxTunnels),
		tlsHandshakeTimeout: tlsHandshakeTimeout,
		connectPeekTimeout:  peekTimeout,
		tunnelIdleTimeout:   idleTimeout,
		maxTunnelLifetime:   maxLifetime,
		listener:            ln,
		activeConns:         make(map[net.Conn]struct{}),
	}
	p.snapshot.Store(buildRuntimeSnapshot(cfg.Policy, dialer, cfg.Secrets))
	p.server = &http.Server{
		Handler:           p,
		MaxHeaderBytes:    defaultMaxHeaderBytes,
		ReadHeaderTimeout: 30 * time.Second,
		IdleTimeout:       defaultServerIdleTimeout,
	}

	p.wg.Add(1)
	go func() {
		defer p.wg.Done()
		_ = p.server.Serve(ln)
	}()

	return p, nil
}

func (p *sandboxProxy) currentSnapshot() *runtimeSnapshot {
	return p.snapshot.Load()
}

func (p *sandboxProxy) updateSnapshot(policy *CompiledPolicy, secrets []runtimeSecret, closeTunnels bool) {
	dialer := NewSafeDialer(policy, p.resolver, p.dialTimeout)
	p.snapshot.Store(buildRuntimeSnapshot(policy, dialer, secrets))
	if closeTunnels {
		p.closeActiveTunnels()
	}
}

func (p *sandboxProxy) closeActiveTunnels() {
	p.closeMu.Lock()
	conns := make([]net.Conn, 0, len(p.activeConns))
	for c := range p.activeConns {
		conns = append(conns, c)
	}
	p.closeMu.Unlock()

	for _, c := range conns {
		_ = c.Close()
	}
}

func (p *sandboxProxy) acquireTunnelSlot() bool {
	select {
	case p.tunnelSem <- struct{}{}:
		return true
	default:
		return false
	}
}

func (p *sandboxProxy) releaseTunnelSlot() {
	<-p.tunnelSem
}

func (p *sandboxProxy) beginTunnel(c net.Conn) bool {
	p.closeMu.Lock()
	defer p.closeMu.Unlock()
	if p.closed {
		return false
	}
	p.activeConns[c] = struct{}{}
	p.wg.Add(1)
	return true
}

func (p *sandboxProxy) trackConn(c net.Conn) bool {
	p.closeMu.Lock()
	defer p.closeMu.Unlock()
	if p.closed {
		return false
	}
	p.activeConns[c] = struct{}{}
	return true
}

func (p *sandboxProxy) untrackConn(c net.Conn) {
	if c == nil {
		return
	}
	p.closeMu.Lock()
	delete(p.activeConns, c)
	p.closeMu.Unlock()
}

func (p *sandboxProxy) endTunnel(conns ...net.Conn) {
	p.closeMu.Lock()
	for _, c := range conns {
		if c != nil {
			delete(p.activeConns, c)
		}
	}
	p.closeMu.Unlock()
	p.wg.Done()
}

func (p *sandboxProxy) Addr() string {
	return p.listener.Addr().String()
}

func (p *sandboxProxy) Port() (uint16, error) {
	tcpAddr, ok := p.listener.Addr().(*net.TCPAddr)
	if !ok || tcpAddr.Port <= 0 || tcpAddr.Port > 65535 {
		return 0, fmt.Errorf("egress: invalid listener address %s", p.listener.Addr().String())
	}
	return uint16(tcpAddr.Port), nil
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

	snap := p.currentSnapshot()

	if r.Host != "" && !hostHeaderMatchesTarget(r.Host, host, port) {
		p.recordAudit(r.Context(), snap, AuditEvent{
			SandboxID:  p.sandboxID,
			PolicyID:   p.policyID,
			Protocol:   "http",
			Method:     r.Method,
			Host:       NormalizeHost(host),
			Port:       port,
			Path:       r.URL.Path,
			Decision:   ActionDeny,
			Reason:     "host_mismatch",
			StatusCode: http.StatusBadRequest,
			DurationMs: time.Since(start).Milliseconds(),
			CreatedAt:  start.UTC(),
		})
		http.Error(w, "request host mismatch", http.StatusBadRequest)
		return
	}

	if leaked := snap.detectPlaceholders(r.Header, ""); len(leaked) > 0 {
		p.recordAudit(r.Context(), snap, AuditEvent{
			SandboxID:  p.sandboxID,
			PolicyID:   p.policyID,
			Protocol:   "http",
			Method:     r.Method,
			Host:       NormalizeHost(host),
			Port:       port,
			Path:       r.URL.Path,
			Decision:   ActionDeny,
			Reason:     "placeholder_over_plaintext_http",
			StatusCode: http.StatusForbidden,
			SecretIDs:  leaked,
			DurationMs: time.Since(start).Milliseconds(),
			CreatedAt:  start.UTC(),
		})
		http.Error(w, "egress policy denied", http.StatusForbidden)
		return
	}

	conn, resolvedIP, reason, err := snap.dialer.DialProtocolHostPort(r.Context(), "http", "tcp", host, port)
	if err != nil {
		status := http.StatusBadGateway
		decision := ActionAllow
		body := "upstream connection failed"
		if isPolicyDenyError(err) {
			status = http.StatusForbidden
			decision = ActionDeny
			body = "egress policy denied"
		}
		p.recordAudit(r.Context(), snap, AuditEvent{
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
		http.Error(w, body, status)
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
	outReq.Host = outReq.URL.Host
	stripHopByHopHeaders(outReq.Header)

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
		p.recordAudit(r.Context(), snap, AuditEvent{
			SandboxID:  p.sandboxID,
			PolicyID:   p.policyID,
			Protocol:   "http",
			Method:     r.Method,
			Host:       NormalizeHost(host),
			Port:       port,
			ResolvedIP: addrString(resolvedIP),
			Path:       r.URL.Path,
			Decision:   ActionAllow,
			Reason:     "upstream_error",
			StatusCode: http.StatusBadGateway,
			BytesSent:  reqBytes.Load(),
			DurationMs: time.Since(start).Milliseconds(),
			CreatedAt:  start.UTC(),
		})
		http.Error(w, "upstream connection failed", http.StatusBadGateway)
		return
	}
	defer resp.Body.Close()

	copyResponseHeaders(w.Header(), resp.Header)
	w.WriteHeader(resp.StatusCode)
	respBytes, _ := io.Copy(w, resp.Body)

	p.recordAudit(r.Context(), snap, AuditEvent{
		SandboxID:     p.sandboxID,
		PolicyID:      p.policyID,
		Protocol:      "http",
		Method:        r.Method,
		Host:          NormalizeHost(host),
		Port:          port,
		ResolvedIP:    addrString(resolvedIP),
		Path:          r.URL.Path,
		Decision:      ActionAllow,
		Reason:        reason,
		StatusCode:    resp.StatusCode,
		BytesSent:     reqBytes.Load(),
		BytesReceived: respBytes,
		DurationMs:    time.Since(start).Milliseconds(),
		CreatedAt:     start.UTC(),
	})
}

func (p *sandboxProxy) handleConnect(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	host, port, err := parseTargetHostPort(r.Host, r.URL.Host, 443)
	if err != nil {
		http.Error(w, "bad CONNECT target", http.StatusBadRequest)
		return
	}

	snap := p.currentSnapshot()
	if snap == nil || snap.policy == nil {
		http.Error(w, "egress policy denied", http.StatusForbidden)
		return
	}

	if _, reason, denied := snap.policy.checkStage1("connect", host, port); denied {
		p.recordAudit(r.Context(), snap, AuditEvent{
			SandboxID:  p.sandboxID,
			PolicyID:   p.policyID,
			Protocol:   "connect",
			Method:     http.MethodConnect,
			Host:       NormalizeHost(host),
			Port:       port,
			Decision:   ActionDeny,
			Reason:     reason,
			StatusCode: http.StatusForbidden,
			DurationMs: time.Since(start).Milliseconds(),
			CreatedAt:  start.UTC(),
		})
		http.Error(w, "egress policy denied", http.StatusForbidden)
		return
	}

	if !p.acquireTunnelSlot() {
		p.recordAudit(r.Context(), snap, AuditEvent{
			SandboxID:  p.sandboxID,
			PolicyID:   p.policyID,
			Protocol:   "connect",
			Method:     http.MethodConnect,
			Host:       NormalizeHost(host),
			Port:       port,
			Decision:   ActionDeny,
			Reason:     "too_many_tunnels",
			StatusCode: http.StatusTooManyRequests,
			DurationMs: time.Since(start).Milliseconds(),
			CreatedAt:  start.UTC(),
		})
		http.Error(w, "too many concurrent tunnels", http.StatusTooManyRequests)
		return
	}
	defer p.releaseTunnelSlot()

	hijacker, ok := w.(http.Hijacker)
	if !ok {
		http.Error(w, "upstream connection failed", http.StatusInternalServerError)
		return
	}
	clientConn, clientBuf, err := hijacker.Hijack()
	if err != nil {
		return
	}

	if !p.beginTunnel(clientConn) {
		_ = clientConn.Close()
		return
	}
	var upstreamConn net.Conn
	defer func() {
		p.endTunnel(clientConn, upstreamConn)
	}()
	defer clientConn.Close()

	if _, err := io.WriteString(clientConn, "HTTP/1.1 200 Connection Established\r\n\r\n"); err != nil {
		return
	}

	matchedSecrets := snap.secretsForHost(host)
	if len(matchedSecrets) > 0 && p.ca != nil {
		upstreamConn = p.serveMITM(r.Context(), start, clientConn, clientBuf, host, port)
		return
	}

	upstreamConn = p.servePassthrough(r.Context(), start, clientConn, clientBuf, host, port)
}

func (p *sandboxProxy) servePassthrough(
	ctx context.Context,
	start time.Time,
	clientConn net.Conn,
	clientBuf *bufio.ReadWriter,
	host string,
	port int,
) net.Conn {
	var clientReader io.Reader = clientConn
	if clientBuf != nil && clientBuf.Reader.Buffered() > 0 {
		clientReader = io.MultiReader(clientBuf.Reader, clientConn)
	}

	sni, peeked, err := peekTLSClientHello(clientReader, clientConn, p.connectPeekTimeout, defaultConnectPeekMaxBytes)
	snap := p.currentSnapshot()
	if err != nil {
		p.recordAudit(ctx, snap, AuditEvent{
			SandboxID:  p.sandboxID,
			PolicyID:   p.policyID,
			Protocol:   "connect",
			Method:     http.MethodConnect,
			Host:       NormalizeHost(host),
			Port:       port,
			Decision:   ActionDeny,
			Reason:     "connect_non_tls",
			StatusCode: http.StatusForbidden,
			DurationMs: time.Since(start).Milliseconds(),
			CreatedAt:  start.UTC(),
		})
		return nil
	}

	if !connectSNIMatchesHost(sni, host) {
		p.recordAudit(ctx, snap, AuditEvent{
			SandboxID:  p.sandboxID,
			PolicyID:   p.policyID,
			Protocol:   "connect",
			Method:     http.MethodConnect,
			Host:       NormalizeHost(host),
			Port:       port,
			Decision:   ActionDeny,
			Reason:     "connect_sni_mismatch",
			StatusCode: http.StatusForbidden,
			DurationMs: time.Since(start).Milliseconds(),
			CreatedAt:  start.UTC(),
		})
		return nil
	}

	upstreamConn, resolvedIP, reason, err := snap.dialer.DialProtocolHostPort(ctx, "connect", "tcp", host, port)
	if err != nil {
		decision := ActionAllow
		status := http.StatusBadGateway
		if isPolicyDenyError(err) {
			decision = ActionDeny
			status = http.StatusForbidden
		}
		p.recordAudit(ctx, snap, AuditEvent{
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
		return nil
	}
	if !p.trackConn(upstreamConn) {
		_ = upstreamConn.Close()
		return nil
	}
	defer upstreamConn.Close()

	maxDeadline := time.Now().Add(p.maxTunnelLifetime)
	lifeTimer := time.AfterFunc(p.maxTunnelLifetime, func() {
		_ = clientConn.Close()
		_ = upstreamConn.Close()
	})
	defer lifeTimer.Stop()

	replayReader := io.MultiReader(bytes.NewReader(peeked), clientReader)

	var sent, received int64
	var wg sync.WaitGroup
	wg.Add(2)

	go func() {
		defer wg.Done()
		n, _ := copyWithIdleTimeout(upstreamConn, replayReader, clientConn, p.tunnelIdleTimeout, maxDeadline)
		atomic.StoreInt64(&sent, n)
		closeWrite(upstreamConn)
	}()

	go func() {
		defer wg.Done()
		n, _ := copyWithIdleTimeout(clientConn, upstreamConn, upstreamConn, p.tunnelIdleTimeout, maxDeadline)
		atomic.StoreInt64(&received, n)
		closeWrite(clientConn)
	}()

	wg.Wait()

	p.recordAudit(ctx, p.currentSnapshot(), AuditEvent{
		SandboxID:     p.sandboxID,
		PolicyID:      p.policyID,
		Protocol:      "connect",
		Method:        http.MethodConnect,
		Host:          NormalizeHost(host),
		Port:          port,
		ResolvedIP:    addrString(resolvedIP),
		Decision:      ActionAllow,
		Reason:        reason,
		StatusCode:    http.StatusOK,
		BytesSent:     atomic.LoadInt64(&sent),
		BytesReceived: atomic.LoadInt64(&received),
		DurationMs:    time.Since(start).Milliseconds(),
		CreatedAt:     start.UTC(),
	})
	return upstreamConn
}

func (p *sandboxProxy) serveMITM(
	ctx context.Context,
	start time.Time,
	clientConn net.Conn,
	clientBuf *bufio.ReadWriter,
	host string,
	port int,
) net.Conn {
	wrappedClient := clientConn
	if clientBuf != nil && clientBuf.Reader.Buffered() > 0 {
		wrappedClient = &bufferedConn{Conn: clientConn, reader: io.MultiReader(clientBuf.Reader, clientConn)}
	}

	tlsClient := tls.Server(wrappedClient, p.ca.TLSConfigForHost(host))
	clientHSCtx, cancelClientHS := context.WithTimeout(ctx, p.tlsHandshakeTimeout)
	err := tlsClient.HandshakeContext(clientHSCtx)
	cancelClientHS()
	if err != nil {
		reason := "client_tls_handshake_failed"
		decision := ActionAllow
		status := http.StatusBadGateway
		if errors.Is(err, ErrPolicyDenied) {
			reason = "client_tls_sni_mismatch"
			decision = ActionDeny
			status = http.StatusForbidden
		}
		p.recordAudit(ctx, p.currentSnapshot(), AuditEvent{
			SandboxID:  p.sandboxID,
			PolicyID:   p.policyID,
			Protocol:   "https_mitm",
			Method:     http.MethodConnect,
			Host:       NormalizeHost(host),
			Port:       port,
			Decision:   decision,
			Reason:     reason,
			StatusCode: status,
			DurationMs: time.Since(start).Milliseconds(),
			CreatedAt:  time.Now().UTC(),
		})
		return nil
	}
	defer tlsClient.Close()

	snap := p.currentSnapshot()
	upstreamConn, resolvedIP, reason, err := snap.dialer.DialProtocolHostPort(ctx, "connect", "tcp", host, port)
	if err != nil {
		decision := ActionAllow
		status := http.StatusBadGateway
		if isPolicyDenyError(err) {
			decision = ActionDeny
			status = http.StatusForbidden
		}
		p.recordAudit(ctx, snap, AuditEvent{
			SandboxID:  p.sandboxID,
			PolicyID:   p.policyID,
			Protocol:   "https_mitm",
			Method:     http.MethodConnect,
			Host:       NormalizeHost(host),
			Port:       port,
			ResolvedIP: addrString(resolvedIP),
			Decision:   decision,
			Reason:     reason,
			StatusCode: status,
			DurationMs: time.Since(start).Milliseconds(),
			CreatedAt:  time.Now().UTC(),
		})
		return nil
	}
	if !p.trackConn(upstreamConn) {
		_ = upstreamConn.Close()
		return nil
	}
	defer upstreamConn.Close()

	upstreamTLS := p.upstreamTLSForHost(host)
	tlsUpstream := tls.Client(upstreamConn, upstreamTLS)
	upHSCtx, cancelUpHS := context.WithTimeout(ctx, p.tlsHandshakeTimeout)
	err = tlsUpstream.HandshakeContext(upHSCtx)
	cancelUpHS()
	if err != nil {
		p.recordAudit(ctx, p.currentSnapshot(), AuditEvent{
			SandboxID:  p.sandboxID,
			PolicyID:   p.policyID,
			Protocol:   "https_mitm",
			Method:     http.MethodConnect,
			Host:       NormalizeHost(host),
			Port:       port,
			ResolvedIP: addrString(resolvedIP),
			Decision:   ActionAllow,
			Reason:     "upstream_tls_handshake_failed",
			StatusCode: http.StatusBadGateway,
			CreatedAt:  time.Now().UTC(),
		})
		return upstreamConn
	}
	defer tlsUpstream.Close()

	maxDeadline := time.Now().Add(p.maxTunnelLifetime)
	lifeTimer := time.AfterFunc(p.maxTunnelLifetime, func() {
		_ = clientConn.Close()
		_ = upstreamConn.Close()
	})
	defer lifeTimer.Stop()

	clientReader := bufio.NewReader(tlsClient)
	upstreamReader := bufio.NewReader(tlsUpstream)
	resolvedIPStr := addrString(resolvedIP)

	for {
		reqStart := time.Now()
		_ = tlsClient.SetReadDeadline(minTime(time.Now().Add(p.tunnelIdleTimeout), maxDeadline))
		req, err := http.ReadRequest(clientReader)
		if err != nil {
			return upstreamConn
		}

		snap = p.currentSnapshot()
		if snap == nil || snap.policy == nil {
			writeRawHTTPResponse(tlsClient, http.StatusForbidden, "Forbidden", "egress policy denied\n")
			return upstreamConn
		}
		if _, denyReason, denied := snap.policy.checkStage1("connect", host, port); denied {
			writeRawHTTPResponse(tlsClient, http.StatusForbidden, "Forbidden", "egress policy denied\n")
			p.recordAudit(ctx, snap, AuditEvent{
				SandboxID:  p.sandboxID,
				PolicyID:   p.policyID,
				Protocol:   "https_mitm",
				Method:     req.Method,
				Host:       NormalizeHost(host),
				Port:       port,
				ResolvedIP: resolvedIPStr,
				Path:       req.URL.Path,
				Decision:   ActionDeny,
				Reason:     denyReason,
				StatusCode: http.StatusForbidden,
				DurationMs: time.Since(reqStart).Milliseconds(),
				CreatedAt:  reqStart.UTC(),
			})
			return upstreamConn
		}

		if req.Host == "" || !hostHeaderMatchesTarget(req.Host, host, port) ||
			(req.URL.Host != "" && !hostHeaderMatchesTarget(req.URL.Host, host, port)) {
			writeRawHTTPResponse(tlsClient, http.StatusMisdirectedRequest, "Misdirected Request", "misdirected request\n")
			p.recordAudit(ctx, snap, AuditEvent{
				SandboxID:  p.sandboxID,
				PolicyID:   p.policyID,
				Protocol:   "https_mitm",
				Method:     req.Method,
				Host:       NormalizeHost(host),
				Port:       port,
				ResolvedIP: resolvedIPStr,
				Path:       req.URL.Path,
				Decision:   ActionDeny,
				Reason:     "mitm_host_mismatch",
				StatusCode: http.StatusMisdirectedRequest,
				DurationMs: time.Since(reqStart).Milliseconds(),
				CreatedAt:  reqStart.UTC(),
			})
			return upstreamConn
		}

		if leaked := snap.detectPlaceholders(req.Header, host); len(leaked) > 0 {
			writeRawHTTPResponse(tlsClient, http.StatusForbidden, "Forbidden", "egress policy denied\n")
			p.recordAudit(ctx, snap, AuditEvent{
				SandboxID:  p.sandboxID,
				PolicyID:   p.policyID,
				Protocol:   "https_mitm",
				Method:     req.Method,
				Host:       NormalizeHost(host),
				Port:       port,
				ResolvedIP: resolvedIPStr,
				Path:       req.URL.Path,
				Decision:   ActionDeny,
				Reason:     "placeholder_host_mismatch",
				StatusCode: http.StatusForbidden,
				SecretIDs:  leaked,
				DurationMs: time.Since(reqStart).Milliseconds(),
				CreatedAt:  reqStart.UTC(),
			})
			return upstreamConn
		}

		req.RequestURI = ""
		stripHopByHopHeaders(req.Header)
		injectedIDs := snap.injectSecrets(host, req.Header)

		var reqBytes atomic.Int64
		if req.Body != nil {
			req.Body = &countingReadCloser{rc: req.Body, count: &reqBytes}
		}

		opDeadline := minTime(time.Now().Add(p.tunnelIdleTimeout), maxDeadline)
		_ = tlsUpstream.SetDeadline(opDeadline)
		if err := req.Write(tlsUpstream); err != nil {
			p.recordAudit(ctx, snap, AuditEvent{
				SandboxID:      p.sandboxID,
				PolicyID:       p.policyID,
				Protocol:       "https_mitm",
				Method:         req.Method,
				Host:           NormalizeHost(host),
				Port:           port,
				ResolvedIP:     resolvedIPStr,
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
			return upstreamConn
		}

		resp, err := http.ReadResponse(upstreamReader, req)
		if err != nil {
			p.recordAudit(ctx, snap, AuditEvent{
				SandboxID:      p.sandboxID,
				PolicyID:       p.policyID,
				Protocol:       "https_mitm",
				Method:         req.Method,
				Host:           NormalizeHost(host),
				Port:           port,
				ResolvedIP:     resolvedIPStr,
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
			return upstreamConn
		}

		var respBytes atomic.Int64
		if resp.Body != nil {
			resp.Body = &countingReadCloser{rc: resp.Body, count: &respBytes}
		}
		_ = tlsClient.SetWriteDeadline(minTime(time.Now().Add(p.tunnelIdleTimeout), maxDeadline))
		writeErr := resp.Write(tlsClient)
		_ = resp.Body.Close()

		p.recordAudit(ctx, snap, AuditEvent{
			SandboxID:      p.sandboxID,
			PolicyID:       p.policyID,
			Protocol:       "https_mitm",
			Method:         req.Method,
			Host:           NormalizeHost(host),
			Port:           port,
			ResolvedIP:     resolvedIPStr,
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
			return upstreamConn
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

func (p *sandboxProxy) recordAudit(ctx context.Context, snap *runtimeSnapshot, ev AuditEvent) {
	if p.stats != nil {
		switch ev.Decision {
		case ActionAllow:
			p.stats.requestsAllow.Add(1)
		case ActionDeny:
			p.stats.requestsDeny.Add(1)
		}
		if ev.BytesSent > 0 {
			p.stats.bytesSent.Add(ev.BytesSent)
		}
		if ev.BytesReceived > 0 {
			p.stats.bytesReceived.Add(ev.BytesReceived)
		}
	}
	if p.audit == nil {
		return
	}
	var secretVals []string
	if snap != nil {
		secretVals = snap.secretValues
	}
	redacted := RedactAuditEvent(ev, secretVals)
	auditCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	start := time.Now()
	err := p.audit.Record(auditCtx, redacted)
	elapsed := time.Since(start)
	if p.stats != nil {
		p.stats.auditDur.observe(elapsed)
	}
	if err != nil {
		if p.stats != nil {
			p.stats.auditErrors.Add(1)
		}
		if p.logger != nil {
			p.logger.Warn("egress.audit_record_failed", "sandbox_id", p.sandboxID, "error", err)
		}
	}
}

func writeRawHTTPResponse(w io.Writer, status int, statusText, body string) {
	_, _ = fmt.Fprintf(
		w,
		"HTTP/1.1 %d %s\r\nContent-Type: text/plain; charset=utf-8\r\nContent-Length: %d\r\nConnection: close\r\n\r\n%s",
		status, statusText, len(body), body,
	)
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

func hostHeaderMatchesTarget(hostHeader, targetHost string, targetPort int) bool {
	trimmed := strings.TrimSpace(hostHeader)
	if trimmed == "" {
		return false
	}
	normTarget := NormalizeHost(targetHost)
	if h, pStr, err := net.SplitHostPort(trimmed); err == nil {
		p, err := strconv.Atoi(pStr)
		if err != nil || p != targetPort {
			return false
		}
		return NormalizeHost(h) == normTarget
	}
	return NormalizeHost(trimmed) == normTarget
}

func connectSNIMatchesHost(sni, connectHost string) bool {
	normHost := NormalizeHost(connectHost)
	if normHost == "" {
		return false
	}
	if _, err := netip.ParseAddr(normHost); err == nil {

		return sni == "" || NormalizeHost(sni) == normHost
	}
	if sni == "" {
		return false
	}
	return NormalizeHost(sni) == normHost
}

var (
	errPeekComplete = errors.New("egress: tls client hello peeked")
	errPeekReadOnly = errors.New("egress: peek conn is read-only")
	errPeekTooLarge = errors.New("egress: tls client hello exceeds max peek size")
)

func peekTLSClientHello(r io.Reader, conn net.Conn, timeout time.Duration, maxBytes int) (string, []byte, error) {
	if timeout <= 0 {
		timeout = defaultConnectPeekTimeout
	}
	if maxBytes <= 0 {
		maxBytes = defaultConnectPeekMaxBytes
	}
	_ = conn.SetReadDeadline(time.Now().Add(timeout))
	defer conn.SetReadDeadline(time.Time{})

	pc := &peekConn{
		reader:   r,
		maxBytes: maxBytes,
	}

	var (
		sni            string
		gotClientHello bool
	)
	tlsSrv := tls.Server(pc, &tls.Config{
		MinVersion: tls.VersionTLS10,
		GetConfigForClient: func(hello *tls.ClientHelloInfo) (*tls.Config, error) {
			sni = hello.ServerName
			gotClientHello = true
			return nil, errPeekComplete
		},
	})
	err := tlsSrv.Handshake()
	if !errors.Is(err, errPeekComplete) || !gotClientHello {
		if err == nil {
			err = errors.New("egress: invalid TLS ClientHello")
		}
		return "", nil, err
	}
	return sni, pc.buf.Bytes(), nil
}

type peekConn struct {
	reader   io.Reader
	buf      bytes.Buffer
	maxBytes int
}

func (c *peekConn) Read(p []byte) (int, error) {
	remaining := c.maxBytes - c.buf.Len()
	if remaining <= 0 {
		return 0, errPeekTooLarge
	}
	if len(p) > remaining {
		p = p[:remaining]
	}
	n, err := c.reader.Read(p)
	if n > 0 {
		c.buf.Write(p[:n])
	}
	return n, err
}

func (c *peekConn) Write(_ []byte) (int, error)        { return 0, errPeekReadOnly }
func (c *peekConn) Close() error                       { return nil }
func (c *peekConn) LocalAddr() net.Addr                { return dummyAddr{} }
func (c *peekConn) RemoteAddr() net.Addr               { return dummyAddr{} }
func (c *peekConn) SetDeadline(_ time.Time) error      { return nil }
func (c *peekConn) SetReadDeadline(_ time.Time) error  { return nil }
func (c *peekConn) SetWriteDeadline(_ time.Time) error { return nil }

type dummyAddr struct{}

func (dummyAddr) Network() string { return "tcp" }
func (dummyAddr) String() string  { return "0.0.0.0:0" }

func copyWithIdleTimeout(dst net.Conn, src io.Reader, srcConn net.Conn, idleTimeout time.Duration, maxDeadline time.Time) (int64, error) {
	buf := make([]byte, 32*1024)
	var total int64
	for {
		_ = srcConn.SetReadDeadline(minTime(time.Now().Add(idleTimeout), maxDeadline))
		nr, er := src.Read(buf)
		if nr > 0 {
			_ = dst.SetWriteDeadline(minTime(time.Now().Add(idleTimeout), maxDeadline))
			nw, ew := dst.Write(buf[:nr])
			if nw > 0 {
				total += int64(nw)
			}
			if ew != nil {
				return total, ew
			}
			if nr != nw {
				return total, io.ErrShortWrite
			}
		}
		if er != nil {
			if errors.Is(er, io.EOF) {
				return total, nil
			}
			return total, er
		}
	}
}

func minTime(a, b time.Time) time.Time {
	if a.Before(b) {
		return a
	}
	return b
}

var hopByHopHeaders = []string{
	"Connection",
	"Proxy-Connection",
	"Keep-Alive",
	"Proxy-Authenticate",
	"Proxy-Authorization",
	"Te",
	"Trailers",
	"Transfer-Encoding",
	"Upgrade",
}

func stripHopByHopHeaders(h http.Header) {
	if connHdr := h.Get("Connection"); connHdr != "" {
		for _, field := range strings.Split(connHdr, ",") {
			if f := strings.TrimSpace(field); f != "" {
				h.Del(f)
			}
		}
	}
	for _, k := range hopByHopHeaders {
		h.Del(k)
	}
}

func copyResponseHeaders(dst, src http.Header) {
	skip := make(map[string]struct{}, len(hopByHopHeaders))
	for _, k := range hopByHopHeaders {
		skip[textproto.CanonicalMIMEHeaderKey(k)] = struct{}{}
	}
	for _, connVal := range src.Values("Connection") {
		for _, field := range strings.Split(connVal, ",") {
			if f := strings.TrimSpace(field); f != "" {
				skip[textproto.CanonicalMIMEHeaderKey(f)] = struct{}{}
			}
		}
	}
	for k, vals := range src {
		if _, isHop := skip[textproto.CanonicalMIMEHeaderKey(k)]; isHop {
			continue
		}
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

func addrString(addr interface {
	IsValid() bool
	String() string
}) string {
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
