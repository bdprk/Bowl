package egress

import (
	"context"
	"crypto/tls"
	"fmt"
	"log/slog"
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
	Logger            *slog.Logger
}

type Manager interface {
	Store
	Attach(ctx context.Context, opts AttachOptions) (Attachment, error)
	Detach(ctx context.Context, sandboxID string) error
	GetAttachment(sandboxID string) (Attachment, bool)
}

type attachedSandbox struct {
	attachment    Attachment
	proxy         *sandboxProxy
	policyID      PolicyID
	inlineSecrets []runtimeSecret
}

type manager struct {
	store             *pgStore
	isolator          NetIsolator
	resolver          HostResolver
	auditSink         AuditSink
	memAudit          *MemoryAuditSink
	dialTimeout       time.Duration
	upstreamTLSConfig *tls.Config
	logger            *slog.Logger
	stats             managerStats

	mu       sync.Mutex
	closed   bool
	attached map[string]*attachedSandbox
}

var _ StatsProvider = (*manager)(nil)

func (m *manager) Stats() Stats {
	return m.stats.snapshot()
}

func NewManager(ctx context.Context, opts ManagerOptions) (Manager, error) {
	if ctx == nil {
		return nil, ErrNilContext
	}
	if opts.Isolator == nil {
		return nil, fmt.Errorf("%w: isolator is required", ErrInvalidInput)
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

	logger := opts.Logger
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}

	return &manager{
		store:             store,
		isolator:          opts.Isolator,
		resolver:          opts.Resolver,
		auditSink:         auditSink,
		memAudit:          memAudit,
		dialTimeout:       opts.DialTimeout,
		upstreamTLSConfig: opts.UpstreamTLSConfig,
		logger:            logger,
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

	pol, dbSecrets, inlineSecrets, err := m.resolveAttachPolicy(ctx, opts)
	if err != nil {
		return Attachment{}, err
	}
	secrets := combineSecrets(dbSecrets, inlineSecrets)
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
		Resolver:          m.resolver,
		DialTimeout:       m.dialTimeout,
		Dialer:            dialer,
		Audit:             m.auditSink,
		UpstreamTLSConfig: m.upstreamTLSConfig,
		Logger:            m.logger,
		Stats:             &m.stats,
	})
	if err != nil {
		_ = m.isolator.Teardown(context.Background(), opts.SandboxID)
		return Attachment{}, err
	}

	proxyPort, err := proxy.Port()
	if err != nil {
		_ = proxy.Close()
		_ = m.isolator.Teardown(context.Background(), opts.SandboxID)
		return Attachment{}, err
	}
	if err := m.isolator.Activate(ctx, opts.SandboxID, proxyPort); err != nil {
		_ = proxy.Close()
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
		attachment:    att,
		proxy:         proxy,
		policyID:      opts.PolicyID,
		inlineSecrets: inlineSecrets,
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

func (m *manager) resolveAttachPolicy(ctx context.Context, opts AttachOptions) (Policy, []runtimeSecret, []runtimeSecret, error) {
	var pol Policy
	var dbSecrets []runtimeSecret

	switch {
	case opts.PolicyID != "":
		if m.store == nil {
			return Policy{}, nil, nil, fmt.Errorf("%w: persistent store not configured for PolicyID", ErrInvalidInput)
		}
		var err error
		pol, dbSecrets, err = m.store.resolvePolicyAndSecrets(ctx, opts.PolicyID)
		if err != nil {
			return Policy{}, nil, nil, err
		}
	case opts.InlinePolicy != nil:
		pol = *opts.InlinePolicy
	default:
		pol = DefaultPolicy()
	}

	var inlineSecrets []runtimeSecret
	for _, s := range opts.InlineSecrets {
		if s.Value == "" {
			return Policy{}, nil, nil, fmt.Errorf("%w: inline secret value must not be empty", ErrInvalidInput)
		}
		hosts, headers, err := validateSecretFields(s.Placeholder, s.AllowedHosts, s.HeaderNames)
		if err != nil {
			return Policy{}, nil, nil, err
		}
		id := s.ID
		if id == "" {
			id = SecretID("inline-" + s.Name)
		}
		inlineSecrets = append(inlineSecrets, runtimeSecret{
			ID:           id,
			Name:         s.Name,
			Placeholder:  s.Placeholder,
			Value:        s.Value,
			AllowedHosts: hosts,
			HeaderNames:  headers,
		})
	}
	return pol, dbSecrets, inlineSecrets, nil
}

func combineSecrets(dbSecrets, inlineSecrets []runtimeSecret) []runtimeSecret {
	if len(dbSecrets) == 0 && len(inlineSecrets) == 0 {
		return nil
	}
	out := make([]runtimeSecret, 0, len(dbSecrets)+len(inlineSecrets))
	out = append(out, dbSecrets...)
	out = append(out, inlineSecrets...)
	return out
}

func (m *manager) attachedForPolicy(policyID PolicyID) []*attachedSandbox {
	m.mu.Lock()
	defer m.mu.Unlock()
	var list []*attachedSandbox
	for _, entry := range m.attached {
		if entry != nil && entry.proxy != nil && entry.policyID == policyID {
			list = append(list, entry)
		}
	}
	return list
}

func (m *manager) allPolicyBackedAttached() []*attachedSandbox {
	m.mu.Lock()
	defer m.mu.Unlock()
	var list []*attachedSandbox
	for _, entry := range m.attached {
		if entry != nil && entry.proxy != nil && entry.policyID != "" {
			list = append(list, entry)
		}
	}
	return list
}

func (m *manager) refreshPolicySandboxes(ctx context.Context, policyID PolicyID, closeTunnels bool) {
	if m.store == nil {
		return
	}
	targets := m.attachedForPolicy(policyID)
	if len(targets) == 0 {
		return
	}
	pol, dbSecrets, err := m.store.resolvePolicyAndSecrets(ctx, policyID)
	if err != nil {
		m.failClosedSandboxes(targets)
		return
	}
	compiled, err := CompilePolicy(pol)
	if err != nil {
		m.failClosedSandboxes(targets)
		return
	}
	for _, entry := range targets {
		entry.proxy.updateSnapshot(compiled, combineSecrets(dbSecrets, entry.inlineSecrets), closeTunnels)
	}
}

func (m *manager) failClosedSandboxes(targets []*attachedSandbox) {
	if len(targets) == 0 {
		return
	}
	denyAll, _ := CompilePolicy(DefaultPolicy())
	for _, entry := range targets {
		entry.proxy.updateSnapshot(denyAll, nil, true)
	}
}

func (m *manager) refreshSandboxesForSecret(ctx context.Context, secretID SecretID, affected []*attachedSandbox) {
	if m.store == nil {
		return
	}
	candidates := affected
	if candidates == nil {
		candidates = m.allPolicyBackedAttached()
	}
	if len(candidates) == 0 {
		return
	}

	byPolicy := make(map[PolicyID][]*attachedSandbox)
	for _, entry := range candidates {
		byPolicy[entry.policyID] = append(byPolicy[entry.policyID], entry)
	}

	for policyID, entries := range byPolicy {
		pol, dbSecrets, err := m.store.resolvePolicyAndSecrets(ctx, policyID)
		if err != nil {
			m.failClosedSandboxes(entries)
			continue
		}
		compiled, err := CompilePolicy(pol)
		if err != nil {
			m.failClosedSandboxes(entries)
			continue
		}
		hasInPolicy := false
		for _, s := range dbSecrets {
			if s.ID == secretID {
				hasInPolicy = true
				break
			}
		}
		for _, entry := range entries {
			if affected == nil && !hasInPolicy && !entry.proxy.currentSnapshot().hasSecretID(secretID) {
				continue
			}
			entry.proxy.updateSnapshot(compiled, combineSecrets(dbSecrets, entry.inlineSecrets), true)
		}
	}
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
	pol, err := s.UpdatePolicy(ctx, id, opts)
	if err != nil {
		return Policy{}, err
	}
	m.refreshPolicySandboxes(ctx, id, true)
	return pol, nil
}

func (m *manager) DeletePolicy(ctx context.Context, id PolicyID) error {
	s, err := m.requireStore()
	if err != nil {
		return err
	}
	if err := s.DeletePolicy(ctx, id); err != nil {
		return err
	}
	m.failClosedSandboxes(m.attachedForPolicy(id))
	return nil
}

func (m *manager) BindSecret(ctx context.Context, policyID PolicyID, secretID SecretID) error {
	s, err := m.requireStore()
	if err != nil {
		return err
	}
	if err := s.BindSecret(ctx, policyID, secretID); err != nil {
		return err
	}
	m.refreshPolicySandboxes(ctx, policyID, false)
	return nil
}

func (m *manager) UnbindSecret(ctx context.Context, policyID PolicyID, secretID SecretID) error {
	s, err := m.requireStore()
	if err != nil {
		return err
	}
	if err := s.UnbindSecret(ctx, policyID, secretID); err != nil {
		return err
	}
	m.refreshPolicySandboxes(ctx, policyID, true)
	return nil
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
	sec, err := s.UpdateSecret(ctx, id, opts)
	if err != nil {
		return Secret{}, err
	}
	m.refreshSandboxesForSecret(ctx, id, nil)
	return sec, nil
}

func (m *manager) DeleteSecret(ctx context.Context, id SecretID) error {
	s, err := m.requireStore()
	if err != nil {
		return err
	}
	var affected []*attachedSandbox
	for _, entry := range m.allPolicyBackedAttached() {
		if entry.proxy.currentSnapshot().hasSecretID(id) {
			affected = append(affected, entry)
		}
	}
	if err := s.DeleteSecret(ctx, id); err != nil {
		return err
	}
	if len(affected) > 0 {
		m.refreshSandboxesForSecret(ctx, id, affected)
	}
	return nil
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
