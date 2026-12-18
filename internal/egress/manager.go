package egress

import (
	"context"
	"crypto/tls"
	"fmt"
	"net"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

type AttachOptions struct {
	SandboxID     string
	PolicyID      PolicyID
	InlinePolicy  *Policy
	InlineSecrets []InlineSecret
}

type Attachment struct {
	SandboxID     string
	PolicyID      PolicyID
	ProxyAddr     string
	ProxyURL      string
	TapDeviceName string
	HostIP        string
	GuestIP       string
	SubnetCIDR    string
	GuestMAC      string
	CACertPEM     []byte
	Env           map[string]string
}

type ManagerOptions struct {
	DB                *pgxpool.Pool
	MasterKey         []byte
	SkipMigrate       bool
	Isolator          NetIsolator
	Resolver          HostResolver
	AuditSink         AuditSink
	DialTimeout       time.Duration
	UpstreamTLSConfig *tls.Config
}

type Manager interface {
	Store
	Attach(ctx context.Context, opts AttachOptions) (Attachment, error)
	Detach(ctx context.Context, sandboxID string) error
	GetAttachment(sandboxID string) (Attachment, bool)
}

type attachedSandbox struct {
	attachment Attachment
	proxy      *sandboxProxy
}

type manager struct {
	store             *pgStore
	isolator          NetIsolator
	resolver          HostResolver
	auditSink         AuditSink
	memAudit          *MemoryAuditSink
	dialTimeout       time.Duration
	upstreamTLSConfig *tls.Config

	mu       sync.Mutex
	closed   bool
	attached map[string]*attachedSandbox
}

func NewManager(ctx context.Context, opts ManagerOptions) (Manager, error) {
	if ctx == nil {
		return nil, ErrNilContext
	}
	var store *pgStore
	if opts.DB != nil {
		var err error
		store, err = newPGStore(ctx, StoreOptions{
			DB:          opts.DB,
			MasterKey:   opts.MasterKey,
			SkipMigrate: opts.SkipMigrate,
		})
		if err != nil {
			return nil, err
		}
	}

	isolator := opts.Isolator
	if isolator == nil {
		isolator = NewLoopbackIsolator()
	}

	var memAudit *MemoryAuditSink
	auditSink := opts.AuditSink
	if auditSink == nil {
		if store != nil {
			auditSink = store
		} else {
			memAudit = NewMemoryAuditSink()
			auditSink = memAudit
		}
	} else if ms, ok := auditSink.(*MemoryAuditSink); ok {
		memAudit = ms
	}

	return &manager{
		store:             store,
		isolator:          isolator,
		resolver:          opts.Resolver,
		auditSink:         auditSink,
		memAudit:          memAudit,
		dialTimeout:       opts.DialTimeout,
		upstreamTLSConfig: opts.UpstreamTLSConfig,
		attached:          make(map[string]*attachedSandbox),
	}, nil
}

func (m *manager) Attach(ctx context.Context, opts AttachOptions) (Attachment, error) {
	if ctx == nil {
		return Attachment{}, ErrNilContext
	}
	if opts.SandboxID == "" {
		return Attachment{}, fmt.Errorf("%w: sandbox id must not be empty", ErrInvalidInput)
	}
	if opts.PolicyID != "" && opts.InlinePolicy != nil {
		return Attachment{}, fmt.Errorf("%w: specify either PolicyID or InlinePolicy, not both", ErrInvalidInput)
	}

	pol, secrets, err := m.resolveAttachPolicy(ctx, opts)
	if err != nil {
		return Attachment{}, err
	}
	compiled, err := CompilePolicy(pol)
	if err != nil {
		return Attachment{}, err
	}

	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return Attachment{}, ErrClosed
	}
	if _, exists := m.attached[opts.SandboxID]; exists {
		m.mu.Unlock()
		return Attachment{}, fmt.Errorf("%w: %s", ErrAlreadyAttached, opts.SandboxID)
	}
	m.attached[opts.SandboxID] = nil
	m.mu.Unlock()

	cleanupReservation := true
	defer func() {
		if cleanupReservation {
			m.mu.Lock()
			if m.attached[opts.SandboxID] == nil {
				delete(m.attached, opts.SandboxID)
			}
			m.mu.Unlock()
		}
	}()

	alloc, err := m.isolator.Setup(ctx, opts.SandboxID)
	if err != nil {
		return Attachment{}, err
	}

	dialer := NewSafeDialer(compiled, m.resolver, m.dialTimeout)
	proxy, err := newSandboxProxy(proxyConfig{
		SandboxID:         opts.SandboxID,
		PolicyID:          pol.ID,
		Policy:            compiled,
		Secrets:           secrets,
		ListenAddr:        net.JoinHostPort(alloc.HostIP, "0"),
		Dialer:            dialer,
		Audit:             m.auditSink,
		UpstreamTLSConfig: m.upstreamTLSConfig,
	})
	if err != nil {
		_ = m.isolator.Teardown(context.Background(), opts.SandboxID)
		return Attachment{}, err
	}

	proxyURL := proxy.URL()
	att := Attachment{
		SandboxID:     opts.SandboxID,
		PolicyID:      pol.ID,
		ProxyAddr:     proxy.Addr(),
		ProxyURL:      proxyURL,
		TapDeviceName: alloc.DeviceName,
		HostIP:        alloc.HostIP,
		GuestIP:       alloc.GuestIP,
		SubnetCIDR:    alloc.SubnetCIDR,
		GuestMAC:      alloc.GuestMAC,
		CACertPEM:     proxy.CACertPEM(),
		Env: map[string]string{
			"HTTP_PROXY":  proxyURL,
			"HTTPS_PROXY": proxyURL,
			"http_proxy":  proxyURL,
			"https_proxy": proxyURL,
			"NO_PROXY":    "localhost,127.0.0.1",
			"no_proxy":    "localhost,127.0.0.1",
		},
	}

	m.mu.Lock()
	if m.closed {
		delete(m.attached, opts.SandboxID)
		m.mu.Unlock()
		_ = proxy.Close()
		_ = m.isolator.Teardown(context.Background(), opts.SandboxID)
		return Attachment{}, ErrClosed
	}
	m.attached[opts.SandboxID] = &attachedSandbox{
		attachment: att,
		proxy:      proxy,
	}
	cleanupReservation = false
	m.mu.Unlock()

	return cloneAttachment(att), nil
}

func (m *manager) Detach(ctx context.Context, sandboxID string) error {
	if ctx == nil {
		return ErrNilContext
	}
	if sandboxID == "" {
		return fmt.Errorf("%w: sandbox id must not be empty", ErrInvalidInput)
	}
	m.mu.Lock()
	entry, ok := m.attached[sandboxID]
	if !ok || entry == nil {
		m.mu.Unlock()
		return fmt.Errorf("%w: %s", ErrNotAttached, sandboxID)
	}
	delete(m.attached, sandboxID)
	m.mu.Unlock()

	proxyErr := entry.proxy.Close()
	isoErr := m.isolator.Teardown(ctx, sandboxID)
	if proxyErr != nil {
		return proxyErr
	}
	return isoErr
}

func (m *manager) GetAttachment(sandboxID string) (Attachment, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	entry, ok := m.attached[sandboxID]
	if !ok || entry == nil {
		return Attachment{}, false
	}
	return cloneAttachment(entry.attachment), true
}

func (m *manager) Close() error {
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return nil
	}
	m.closed = true
	entries := make(map[string]*attachedSandbox, len(m.attached))
	for k, v := range m.attached {
		entries[k] = v
	}
	clear(m.attached)
	m.mu.Unlock()

	var firstErr error
	for id, entry := range entries {
		if entry != nil && entry.proxy != nil {
			if err := entry.proxy.Close(); err != nil && firstErr == nil {
				firstErr = err
			}
		}
		if err := m.isolator.Teardown(context.Background(), id); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	if err := m.isolator.Close(); err != nil && firstErr == nil {
		firstErr = err
	}
	if m.store != nil {
		if err := m.store.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

func (m *manager) resolveAttachPolicy(ctx context.Context, opts AttachOptions) (Policy, []runtimeSecret, error) {
	var pol Policy
	var secrets []runtimeSecret

	switch {
	case opts.PolicyID != "":
		if m.store == nil {
			return Policy{}, nil, fmt.Errorf("%w: persistent store not configured for PolicyID", ErrInvalidInput)
		}
		var err error
		pol, secrets, err = m.store.resolvePolicyAndSecrets(ctx, opts.PolicyID)
		if err != nil {
			return Policy{}, nil, err
		}
	case opts.InlinePolicy != nil:
		pol = *opts.InlinePolicy
	default:
		pol = DefaultPolicy()
	}

	for _, s := range opts.InlineSecrets {
		if s.Value == "" {
			return Policy{}, nil, fmt.Errorf("%w: inline secret value must not be empty", ErrInvalidInput)
		}
		hosts, headers, err := validateSecretFields(s.Placeholder, s.AllowedHosts, s.HeaderNames)
		if err != nil {
			return Policy{}, nil, err
		}
		id := s.ID
		if id == "" {
			id = SecretID("inline-" + s.Name)
		}
		secrets = append(secrets, runtimeSecret{
			ID:           id,
			Name:         s.Name,
			Placeholder:  s.Placeholder,
			Value:        s.Value,
			AllowedHosts: hosts,
			HeaderNames:  headers,
		})
	}
	return pol, secrets, nil
}

func (m *manager) requireStore() (*pgStore, error) {
	if m.store == nil {
		return nil, fmt.Errorf("%w: persistent store not configured", ErrInvalidInput)
	}
	return m.store, nil
}

func (m *manager) CreatePolicy(ctx context.Context, opts CreatePolicyOptions) (Policy, error) {
	s, err := m.requireStore()
	if err != nil {
		return Policy{}, err
	}
	return s.CreatePolicy(ctx, opts)
}

func (m *manager) GetPolicy(ctx context.Context, id PolicyID) (Policy, error) {
	s, err := m.requireStore()
	if err != nil {
		return Policy{}, err
	}
	return s.GetPolicy(ctx, id)
}

func (m *manager) ListPolicies(ctx context.Context) ([]Policy, error) {
	s, err := m.requireStore()
	if err != nil {
		return nil, err
	}
	return s.ListPolicies(ctx)
}

func (m *manager) UpdatePolicy(ctx context.Context, id PolicyID, opts UpdatePolicyOptions) (Policy, error) {
	s, err := m.requireStore()
	if err != nil {
		return Policy{}, err
	}
	return s.UpdatePolicy(ctx, id, opts)
}

func (m *manager) DeletePolicy(ctx context.Context, id PolicyID) error {
	s, err := m.requireStore()
	if err != nil {
		return err
	}
	return s.DeletePolicy(ctx, id)
}

func (m *manager) BindSecret(ctx context.Context, policyID PolicyID, secretID SecretID) error {
	s, err := m.requireStore()
	if err != nil {
		return err
	}
	return s.BindSecret(ctx, policyID, secretID)
}

func (m *manager) UnbindSecret(ctx context.Context, policyID PolicyID, secretID SecretID) error {
	s, err := m.requireStore()
	if err != nil {
		return err
	}
	return s.UnbindSecret(ctx, policyID, secretID)
}

func (m *manager) CreateSecret(ctx context.Context, opts CreateSecretOptions) (Secret, error) {
	s, err := m.requireStore()
	if err != nil {
		return Secret{}, err
	}
	return s.CreateSecret(ctx, opts)
}

func (m *manager) GetSecret(ctx context.Context, id SecretID) (Secret, error) {
	s, err := m.requireStore()
	if err != nil {
		return Secret{}, err
	}
	return s.GetSecret(ctx, id)
}

func (m *manager) ListSecrets(ctx context.Context) ([]Secret, error) {
	s, err := m.requireStore()
	if err != nil {
		return nil, err
	}
	return s.ListSecrets(ctx)
}

func (m *manager) UpdateSecret(ctx context.Context, id SecretID, opts UpdateSecretOptions) (Secret, error) {
	s, err := m.requireStore()
	if err != nil {
		return Secret{}, err
	}
	return s.UpdateSecret(ctx, id, opts)
}

func (m *manager) DeleteSecret(ctx context.Context, id SecretID) error {
	s, err := m.requireStore()
	if err != nil {
		return err
	}
	return s.DeleteSecret(ctx, id)
}

func (m *manager) ListAuditEvents(ctx context.Context, filter AuditFilter) ([]AuditEvent, error) {
	if ctx == nil {
		return nil, ErrNilContext
	}
	if m.store != nil {
		return m.store.ListAuditEvents(ctx, filter)
	}
	if m.memAudit != nil {
		return m.memAudit.List(filter), nil
	}
	return []AuditEvent{}, nil
}

func cloneAttachment(a Attachment) Attachment {
	if len(a.CACertPEM) > 0 {
		pemCopy := make([]byte, len(a.CACertPEM))
		copy(pemCopy, a.CACertPEM)
		a.CACertPEM = pemCopy
	}
	if len(a.Env) > 0 {
		envCopy := make(map[string]string, len(a.Env))
		for k, v := range a.Env {
			envCopy[k] = v
		}
		a.Env = envCopy
	}
	return a
}
