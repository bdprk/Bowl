package sandbox

import (
	"cmp"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/starsrc/bowl/internal/sandbox/agentproto"
	"github.com/starsrc/bowl/internal/sandbox/egress"
	"github.com/starsrc/bowl/internal/sandbox/ingress"
	"github.com/starsrc/bowl/internal/sandbox/metadata/sqlcgen"
	"github.com/starsrc/bowl/internal/sandbox/vhostblk"
	"github.com/starsrc/bowl/internal/sandbox/vmm"
	"github.com/starsrc/bowl/internal/volume"
)

var _ vhostblk.BlockBackend = (*volume.BlockMount)(nil)

const (
	cleanupTimeout                = 10 * time.Second
	startupDBTimeout              = 30 * time.Second
	thawTimeout                   = 5 * time.Second
	agentPollInterval             = 20 * time.Millisecond
	minHeartbeatInterval          = 20 * time.Millisecond
	maxUDSPathLen                 = 100
	defaultGuestCACertPath        = "/run/bowl-egress-ca.pem"
	defaultIngressRateBytesPerSec = 50 << 20
	defaultIngressTokenTTL        = 15 * time.Minute
	ingressHandshakeMaxLineBytes  = 64
	ingressHandshakeTimeout       = 5 * time.Second
)

type runtimePathsProvider interface {
	SandboxRuntimePaths(sandboxID string) vmm.RuntimePaths
}

type cidPool struct {
	mu   sync.Mutex
	next uint32
	used map[uint32]struct{}
	free []uint32
}

func newCIDPool() *cidPool {
	return &cidPool{
		next: 3,
		used: make(map[uint32]struct{}),
	}
}

func (p *cidPool) acquire() (uint32, error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	if n := len(p.free); n > 0 {
		cid := p.free[n-1]
		p.free = p.free[:n-1]
		p.used[cid] = struct{}{}
		return cid, nil
	}

	start := p.next
	if start < 3 {
		start = 3
	}
	cand := start
	for {
		if _, inUse := p.used[cand]; !inUse {
			p.used[cand] = struct{}{}
			if cand == math.MaxUint32 {
				p.next = 3
			} else {
				p.next = cand + 1
			}
			return cand, nil
		}
		if cand == math.MaxUint32 {
			cand = 3
		} else {
			cand++
		}
		if cand == start {
			return 0, fmt.Errorf("%w: no available vsock CIDs", ErrInvalidInput)
		}
	}
}

func (p *cidPool) release(cid uint32) {
	if cid < 3 {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if _, ok := p.used[cid]; !ok {
		return
	}
	delete(p.used, cid)
	p.free = append(p.free, cid)
}

type bwTokenBucket struct {
	mu     sync.Mutex
	rate   float64
	burst  float64
	tokens float64
	last   time.Time
}

func newBWTokenBucket(bytesPerSec int64) *bwTokenBucket {
	if bytesPerSec <= 0 {
		return nil
	}
	burst := float64(bytesPerSec) / 10
	if burst < 64<<10 {
		burst = 64 << 10
	}
	if float64(bytesPerSec) < burst {
		burst = float64(bytesPerSec)
	}
	return &bwTokenBucket{
		rate:   float64(bytesPerSec),
		burst:  burst,
		tokens: burst,
		last:   time.Now(),
	}
}

func (b *bwTokenBucket) wait(n int) {
	if b == nil || n <= 0 {
		return
	}
	b.mu.Lock()
	now := time.Now()
	if elapsed := now.Sub(b.last).Seconds(); elapsed > 0 {
		b.tokens += elapsed * b.rate
		if b.tokens > b.burst {
			b.tokens = b.burst
		}
		b.last = now
	}
	b.tokens -= float64(n)
	var delay time.Duration
	if b.tokens < 0 {
		delay = time.Duration((-b.tokens / b.rate) * float64(time.Second))
	}
	b.mu.Unlock()
	if delay > 0 {
		time.Sleep(delay)
	}
}

type rateLimitedConn struct {
	net.Conn
	limiter *bwTokenBucket
}

func (c *rateLimitedConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	if n > 0 {
		c.limiter.wait(n)
	}
	return n, err
}

func (c *rateLimitedConn) Write(p []byte) (int, error) {
	const maxChunk = 64 << 10
	written := 0
	for len(p) > 0 {
		chunk := p
		if len(chunk) > maxChunk {
			chunk = p[:maxChunk]
		}
		c.limiter.wait(len(chunk))
		n, err := c.Conn.Write(chunk)
		written += n
		if err != nil {
			return written, err
		}
		p = p[n:]
	}
	return written, nil
}

type closeWriter interface {
	CloseWrite() error
}

func (c *rateLimitedConn) CloseWrite() error {
	if cw, ok := c.Conn.(closeWriter); ok {
		return cw.CloseWrite()
	}
	return nil
}

type instance struct {
	id                SandboxID
	volumeID          volume.VolumeID
	branch            string
	readOnly          bool
	vcpuCount         int
	memSizeMiB        int
	egressPolicyID    egress.PolicyID
	workDir           string
	vhostSocket       string
	vsockSocket       string
	vsockCID          uint32
	agentPort         uint32
	caCertPath        string
	exposedPorts      []uint16
	exposedPortSet    map[uint16]struct{}
	ingressLimiter    *bwTokenBucket
	ingressRegistered bool
	ingressSummary    *IngressSummary
	ingressAuthSecret []byte
	egressAtt         *egress.Attachment
	createdAt         time.Time

	blk       *volume.BlockMount
	blkServer vhostblk.Server
	vm        vmm.VM
	agent     *agentproto.Client

	hbCancel context.CancelFunc
	hbDone   chan struct{}

	commitMu  sync.Mutex
	destroyed bool
	stoppedAt time.Time
}

func (inst *instance) info() Sandbox {
	inst.commitMu.Lock()
	destroyed := inst.destroyed
	stoppedAt := inst.stoppedAt
	inst.commitMu.Unlock()

	status := StatusRunning
	if destroyed {
		status = StatusStopped
	}
	var egressCopy *egress.Attachment
	if inst.egressAtt != nil {
		cp := *inst.egressAtt
		if len(inst.egressAtt.CACertPEM) > 0 {
			cp.CACertPEM = slices.Clone(inst.egressAtt.CACertPEM)
		}
		if len(inst.egressAtt.Env) > 0 {
			cp.Env = make(map[string]string, len(inst.egressAtt.Env))
			for k, v := range inst.egressAtt.Env {
				cp.Env[k] = v
			}
		}
		egressCopy = &cp
	}
	var ingressCopy *IngressSummary
	if inst.ingressSummary != nil {
		cp := *inst.ingressSummary
		ingressCopy = &cp
	}

	sb := Sandbox{
		ID:             inst.id,
		Status:         status,
		VolumeID:       inst.volumeID,
		Branch:         inst.branch,
		ReadOnly:       inst.readOnly,
		VCPUCount:      inst.vcpuCount,
		MemSizeMiB:     inst.memSizeMiB,
		EgressPolicyID: inst.egressPolicyID,
		WorkDir:        inst.workDir,
		VhostSocket:    inst.vhostSocket,
		ExposedPorts:   slices.Clone(inst.exposedPorts),
		Ingress:        ingressCopy,
		Egress:         egressCopy,
		CreatedAt:      inst.createdAt,
		StoppedAt:      stoppedAt,
	}
	if inst.blk != nil {
		sb.BaseCommitID = inst.blk.BaseCommitID()
		sb.BaseLayerID = inst.blk.BaseLayerID()
		sb.MountID = inst.blk.Mount().ID
	}
	return sb
}

type Manager struct {
	db                 *pgxpool.Pool
	queries            *sqlcgen.Queries
	volumes            volume.Store
	egressMgr          egress.Manager
	ingressStore       ingress.RouteStore
	vmmDriver          vmm.Driver
	blockServer        vhostblk.Driver
	images             ImageResolver
	workDir            string
	leaseTTL           time.Duration
	ingressRateBytesPS int64
	logger             *slog.Logger
	traceIDExtractor   func(context.Context) string
	cids               *cidPool

	mu        sync.RWMutex
	closed    bool
	sandboxes map[SandboxID]*instance
}

func NewManager(opts Options) (*Manager, error) {
	if opts.Volumes == nil {
		return nil, fmt.Errorf("%w: Volumes must not be nil", ErrInvalidInput)
	}
	if opts.VMM == nil {
		return nil, fmt.Errorf("%w: VMM must not be nil", ErrInvalidInput)
	}
	if opts.BlockServer == nil {
		return nil, fmt.Errorf("%w: BlockServer must not be nil", ErrInvalidInput)
	}
	if strings.TrimSpace(opts.WorkDir) == "" {
		return nil, fmt.Errorf("%w: WorkDir must not be empty", ErrInvalidInput)
	}
	if opts.LeaseTTL < 0 {
		return nil, fmt.Errorf("%w: LeaseTTL must not be negative", ErrInvalidInput)
	}
	if opts.IngressRateBytesPerSec < 0 {
		return nil, fmt.Errorf("%w: IngressRateBytesPerSec must not be negative", ErrInvalidInput)
	}

	leaseTTL := opts.LeaseTTL
	if leaseTTL == 0 {
		leaseTTL = volume.DefaultMountTTL
	}
	ingressRate := opts.IngressRateBytesPerSec
	if ingressRate == 0 {
		ingressRate = defaultIngressRateBytesPerSec
	}

	if err := os.MkdirAll(filepath.Join(opts.WorkDir, "sandboxes"), 0o700); err != nil {
		return nil, err
	}

	var queries *sqlcgen.Queries
	if opts.DB != nil {
		dbCtx, cancel := context.WithTimeout(context.Background(), startupDBTimeout)
		defer cancel()
		if !opts.SkipMigrate {
			if err := Migrate(dbCtx, opts.DB); err != nil {
				return nil, err
			}
		}
		queries = sqlcgen.New(opts.DB)
		if _, err := queries.ReconcileRunningSandboxes(dbCtx, time.Now().UTC().UnixNano()); err != nil {
			return nil, fmt.Errorf("sandbox: reconcile running sandboxes: %w", err)
		}
	}

	logger := opts.Logger
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}

	return &Manager{
		db:                 opts.DB,
		queries:            queries,
		volumes:            opts.Volumes,
		egressMgr:          opts.Egress,
		ingressStore:       opts.Ingress,
		vmmDriver:          opts.VMM,
		blockServer:        opts.BlockServer,
		images:             opts.Images,
		workDir:            opts.WorkDir,
		leaseTTL:           leaseTTL,
		ingressRateBytesPS: ingressRate,
		logger:             logger,
		traceIDExtractor:   opts.TraceIDExtractor,
		cids:               newCIDPool(),
		sandboxes:          make(map[SandboxID]*instance),
	}, nil
}

func (m *Manager) ActiveCount() int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	count := 0
	for _, inst := range m.sandboxes {
		if inst != nil {
			count++
		}
	}
	return count
}

func (m *Manager) log() *slog.Logger {
	if m.logger == nil {
		return slog.New(slog.DiscardHandler)
	}
	return m.logger
}

func errString(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

func nonNilContext(ctx context.Context) context.Context {
	if ctx == nil {
		return context.Background()
	}
	return ctx
}

func (m *Manager) Egress() egress.Manager {
	return m.egressMgr
}

func (m *Manager) IngressDialer() ingress.GuestDialer {
	return ingress.GuestDialerFunc(func(ctx context.Context, sandboxID string, guestPort uint16) (net.Conn, error) {
		return m.DialIngress(ctx, SandboxID(sandboxID), guestPort)
	})
}

func validateExposedPorts(ports []uint16, agentPort uint32) ([]uint16, map[uint16]struct{}, error) {
	if agentPort == 0 {
		agentPort = agentproto.DefaultPort
	}
	if len(ports) == 0 {
		return nil, nil, nil
	}
	set := make(map[uint16]struct{}, len(ports))
	out := make([]uint16, 0, len(ports))
	for _, p := range ports {
		if p == 0 || uint32(p) == agentproto.DefaultPort || uint32(p) == agentPort {
			return nil, nil, fmt.Errorf("%w: port %d cannot be exposed", ErrInvalidInput, p)
		}
		if _, dup := set[p]; !dup {
			set[p] = struct{}{}
			out = append(out, p)
		}
	}
	slices.Sort(out)
	return out, set, nil
}

func (m *Manager) Create(ctx context.Context, opts CreateOptions) (res Sandbox, retErr error) {
	totalStart := time.Now()
	var (
		id                SandboxID
		volID             volume.VolumeID
		storageStart      time.Time
		storageDone       bool
		storagePrepareDur time.Duration
		vmmBootDur        time.Duration
		agentReadyDur     time.Duration
		bootstrapDur      time.Duration
	)
	defer func() {
		if !storageDone && !storageStart.IsZero() {
			storagePrepareDur = time.Since(storageStart)
		}
		logCtx := nonNilContext(ctx)
		if retErr != nil {
			m.log().ErrorContext(logCtx, "sandbox.create",
				"sandbox_id", string(id),
				"volume_id", string(volID),
				"storage_prepare_ms", storagePrepareDur.Milliseconds(),
				"vmm_boot_ms", vmmBootDur.Milliseconds(),
				"agent_ready_ms", agentReadyDur.Milliseconds(),
				"bootstrap_ms", bootstrapDur.Milliseconds(),
				"total_ms", time.Since(totalStart).Milliseconds(),
				"error", errString(retErr),
			)
			return
		}
		m.log().InfoContext(logCtx, "sandbox.create",
			"sandbox_id", string(id),
			"volume_id", string(volID),
			"storage_prepare_ms", storagePrepareDur.Milliseconds(),
			"vmm_boot_ms", vmmBootDur.Milliseconds(),
			"agent_ready_ms", agentReadyDur.Milliseconds(),
			"bootstrap_ms", bootstrapDur.Milliseconds(),
			"total_ms", time.Since(totalStart).Milliseconds(),
			"error", "",
		)
	}()

	if ctx == nil {
		return Sandbox{}, ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return Sandbox{}, err
	}
	if (opts.Existing == nil) == (opts.NewVolume == nil) {
		return Sandbox{}, fmt.Errorf("%w: exactly one of Existing or NewVolume must be specified", ErrInvalidInput)
	}
	if opts.EgressPolicyID != "" && opts.InlineEgress != nil {
		return Sandbox{}, fmt.Errorf("%w: specify either EgressPolicyID or InlineEgress, not both", ErrInvalidInput)
	}
	if m.egressMgr == nil && (opts.EgressPolicyID != "" || opts.InlineEgress != nil || len(opts.InlineSecrets) > 0) {
		return Sandbox{}, fmt.Errorf("%w: egress options specified but Manager.Egress is nil", ErrInvalidInput)
	}
	if opts.VCPUCount < 0 {
		return Sandbox{}, fmt.Errorf("%w: VCPUCount must not be negative", ErrInvalidInput)
	}
	if opts.MemSizeMiB < 0 {
		return Sandbox{}, fmt.Errorf("%w: MemSizeMiB must not be negative", ErrInvalidInput)
	}

	agentPort := opts.AgentPort
	if agentPort == 0 {
		agentPort = agentproto.DefaultPort
	}
	exposedPorts, exposedPortSet, err := validateExposedPorts(opts.ExposedPorts, agentPort)
	if err != nil {
		return Sandbox{}, err
	}

	if opts.ID != "" {
		if err := ValidateSandboxID(opts.ID); err != nil {
			return Sandbox{}, err
		}
		id = opts.ID
	} else {
		var err error
		id, err = GenerateSandboxID()
		if err != nil {
			return Sandbox{}, err
		}
	}

	if opts.Ingress != nil && m.ingressStore == nil {
		return Sandbox{}, fmt.Errorf("%w: ingress options specified but Manager.Ingress is nil", ErrInvalidInput)
	}
	if opts.Ingress != nil && len(exposedPorts) == 0 {
		return Sandbox{}, fmt.Errorf("%w: ingress options require at least one exposed port", ErrInvalidInput)
	}
	if m.ingressStore != nil && len(exposedPorts) > 0 && opts.Ingress == nil {
		return Sandbox{}, fmt.Errorf("%w: exposed ports require Ingress options when Manager.Ingress is configured", ErrInvalidInput)
	}

	var (
		hasIngressRoute   bool
		ingressRoute      ingress.Route
		ingressSummary    *IngressSummary
		ingressAuthSecret []byte
	)
	if opts.Ingress != nil {
		authSecret := slices.Clone(opts.Ingress.AuthSecret)
		if !opts.Ingress.Public && len(authSecret) == 0 {
			authSecret = make([]byte, ingress.MinAuthSecretBytes)
			if _, err := rand.Read(authSecret); err != nil {
				return Sandbox{}, fmt.Errorf("sandbox: generate ingress auth secret: %w", err)
			}
		}
		ingressRoute = ingress.Route{
			SandboxID:      string(id),
			ExposedPorts:   exposedPortSet,
			Public:         opts.Ingress.Public,
			AuthSecret:     authSecret,
			MaxConns:       opts.Ingress.MaxConns,
			MaxBytesPerSec: opts.Ingress.MaxBytesPerSec,
		}
		if err := ingress.ValidateRoute(ingressRoute); err != nil {
			return Sandbox{}, fmt.Errorf("%w: %w", ErrInvalidInput, err)
		}
		maxConns := ingressRoute.MaxConns
		if maxConns == 0 {
			maxConns = ingress.DefaultMaxConns
		}
		ingressSummary = &IngressSummary{
			Public:         ingressRoute.Public,
			MaxConns:       maxConns,
			MaxBytesPerSec: ingressRoute.MaxBytesPerSec,
		}
		if !ingressRoute.Public {
			ingressAuthSecret = slices.Clone(authSecret)
		}
		hasIngressRoute = true
	}

	var (
		branch       string
		readOnly     bool
		createdVolID volume.VolumeID
	)
	storageStart = time.Now()

	if opts.Existing != nil {
		if err := volume.ValidateVolumeID(opts.Existing.VolumeID); err != nil {
			return Sandbox{}, fmt.Errorf("%w: %v", ErrInvalidInput, err)
		}
		if err := volume.ValidateRefName(opts.Existing.Branch); err != nil {
			return Sandbox{}, fmt.Errorf("%w: %v", ErrInvalidInput, err)
		}
		vol, err := m.volumes.GetVolume(ctx, opts.Existing.VolumeID)
		if err != nil {
			return Sandbox{}, err
		}
		if vol.Kind != volume.VolumeKindRootfs {
			return Sandbox{}, fmt.Errorf("%w: volume %s has kind %q", ErrVolumeKindMismatch, vol.ID, vol.Kind)
		}
		volID = vol.ID
		branch = opts.Existing.Branch
		readOnly = opts.Existing.ReadOnly
	} else {
		if strings.TrimSpace(opts.NewVolume.ImageRef) == "" {
			return Sandbox{}, fmt.Errorf("%w: NewVolume.ImageRef must not be empty", ErrInvalidInput)
		}
		if m.images == nil {
			return Sandbox{}, fmt.Errorf("%w: ImageResolver is required for NewVolume", ErrInvalidInput)
		}
		m.mu.RLock()
		closed := m.closed
		m.mu.RUnlock()
		if closed {
			return Sandbox{}, ErrClosed
		}

		src, err := m.images.Resolve(ctx, opts.NewVolume.ImageRef)
		if err != nil {
			return Sandbox{}, err
		}
		vol, initCommit, err := m.volumes.CreateVolume(ctx, volume.CreateVolumeOptions{
			Name:          opts.NewVolume.VolumeName,
			Kind:          volume.VolumeKindRootfs,
			Rootfs:        &src,
			DefaultBranch: opts.NewVolume.DefaultBranch,
			Quota:         opts.NewVolume.Quota,
			Message:       opts.NewVolume.Message,
			Author:        opts.NewVolume.Author,
		})
		if err != nil {
			return Sandbox{}, err
		}
		createdVolID = vol.ID
		volID = vol.ID
		branch = vol.DefaultBranch

		if _, err := m.volumes.WaitCommitReady(ctx, vol.ID, initCommit.ID); err != nil {
			m.rollbackNewVolume(createdVolID)
			return Sandbox{}, err
		}
	}

	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		m.rollbackNewVolume(createdVolID)
		return Sandbox{}, ErrClosed
	}
	if _, exists := m.sandboxes[id]; exists {
		m.mu.Unlock()
		m.rollbackNewVolume(createdVolID)
		return Sandbox{}, fmt.Errorf("%w: %s", ErrAlreadyExists, id)
	}
	m.sandboxes[id] = nil
	m.mu.Unlock()

	committed := false
	var (
		blk               *volume.BlockMount
		blkSrv            vhostblk.Server
		egressAtt         *egress.Attachment
		vmInst            vmm.VM
		agentCli          *agentproto.Client
		sbWorkDir         string
		chrootInstanceDir string
		vhostSock         string
		vsockPath         string
		vsockCID          uint32
		ingressRegistered bool
		dbInserted        bool
	)
	defer func() {
		if committed {
			return
		}
		if ingressRegistered && m.ingressStore != nil {
			m.ingressStore.Unregister(string(id))
		}
		cleanCtx, cancel := context.WithTimeout(context.Background(), cleanupTimeout)
		defer cancel()
		if dbInserted && m.queries != nil {
			if _, err := m.queries.DeleteSandbox(cleanCtx, string(id)); err != nil {
				m.log().Warn("sandbox.create_rollback_failed", "sandbox_id", string(id), "step", "delete_db", "error", err)
			}
		}
		if agentCli != nil {
			if err := agentCli.Close(); err != nil {
				m.log().Warn("sandbox.create_rollback_failed", "sandbox_id", string(id), "step", "close_agent", "error", err)
			}
		}
		if vmInst != nil {
			if err := vmInst.Stop(cleanCtx); err != nil {
				m.log().Warn("sandbox.create_rollback_failed", "sandbox_id", string(id), "step", "stop_vm", "error", err)
			}
		}
		if blkSrv != nil {
			if err := blkSrv.Close(); err != nil {
				m.log().Warn("sandbox.create_rollback_failed", "sandbox_id", string(id), "step", "close_block_server", "error", err)
			}
		}
		if egressAtt != nil && m.egressMgr != nil {
			if err := m.egressMgr.Detach(cleanCtx, string(id)); err != nil {
				m.log().Warn("sandbox.create_rollback_failed", "sandbox_id", string(id), "step", "detach_egress", "error", err)
			}
		}
		if blk != nil {
			if err := blk.Close(cleanCtx); err != nil {
				m.log().Warn("sandbox.create_rollback_failed", "sandbox_id", string(id), "step", "close_block_mount", "error", err)
			}
		}
		if vhostSock != "" {
			_ = os.Remove(vhostSock)
		}
		if vsockPath != "" {
			_ = os.Remove(vsockPath)
		}
		if sbWorkDir != "" {
			_ = os.RemoveAll(sbWorkDir)
		}
		if chrootInstanceDir != "" {
			_ = os.RemoveAll(chrootInstanceDir)
		}
		if vsockCID >= 3 {
			m.cids.release(vsockCID)
		}
		m.mu.Lock()
		if m.sandboxes[id] == nil {
			delete(m.sandboxes, id)
		}
		m.mu.Unlock()
		m.rollbackNewVolume(createdVolID)
	}()

	mountMode := volume.MountModeRW
	if readOnly {
		mountMode = volume.MountModeRO
	}
	blk, err = m.volumes.OpenBlockMount(ctx, volume.AcquireMountOptions{
		VolumeID:   volID,
		Branch:     branch,
		Mode:       mountMode,
		HolderKind: volume.MountHolderSandbox,
		HolderID:   string(id),
		TTL:        m.leaseTTL,
	})
	if err != nil {
		return Sandbox{}, err
	}

	sbWorkDir = filepath.Join(m.workDir, "sandboxes", string(id))
	if err := os.MkdirAll(sbWorkDir, 0o700); err != nil {
		return Sandbox{}, err
	}

	var runtimePaths vmm.RuntimePaths
	if prov, ok := m.vmmDriver.(runtimePathsProvider); ok {
		runtimePaths = prov.SandboxRuntimePaths(string(id))
	}
	if runtimePaths.UseJailer {
		chrootInstanceDir = filepath.Dir(runtimePaths.ChrootDir)
		if err := os.MkdirAll(runtimePaths.ChrootDir, 0o750); err != nil {
			return Sandbox{}, err
		}
		if len(runtimePaths.HostRootfsSock) >= maxUDSPathLen {
			return Sandbox{}, fmt.Errorf("%w: unix socket path %q length %d >= %d", ErrInvalidInput, runtimePaths.HostRootfsSock, len(runtimePaths.HostRootfsSock), maxUDSPathLen)
		}
		if len(runtimePaths.HostVsockPath) >= maxUDSPathLen {
			return Sandbox{}, fmt.Errorf("%w: unix socket path %q length %d >= %d", ErrInvalidInput, runtimePaths.HostVsockPath, len(runtimePaths.HostVsockPath), maxUDSPathLen)
		}
		vhostSock = runtimePaths.HostRootfsSock
		vsockPath = runtimePaths.HostVsockPath
	} else {
		vhostSock, err = shortUDSPath(sbWorkDir, id, "blk")
		if err != nil {
			return Sandbox{}, err
		}
		vsockPath, err = shortUDSPath(sbWorkDir, id, "vsock")
		if err != nil {
			return Sandbox{}, err
		}
	}

	if err := ctx.Err(); err != nil {
		return Sandbox{}, err
	}
	blkSrv, err = m.blockServer.Serve(context.Background(), vhostSock, blk)
	if err != nil {
		return Sandbox{}, err
	}
	if runtimePaths.UseJailer {
		if err := os.Chmod(vhostSock, 0o660); err != nil && !errors.Is(err, os.ErrNotExist) {
			return Sandbox{}, fmt.Errorf("chmod jailer rootfs socket: %w", err)
		}
		if os.Geteuid() == 0 && runtimePaths.GID > 0 {
			if err := os.Chown(vhostSock, -1, runtimePaths.GID); err != nil && !errors.Is(err, os.ErrNotExist) {
				return Sandbox{}, fmt.Errorf("chown jailer rootfs socket: %w", err)
			}
		}
	}

	if m.egressMgr != nil {
		att, err := m.egressMgr.Attach(ctx, egress.AttachOptions{
			SandboxID:     string(id),
			PolicyID:      opts.EgressPolicyID,
			InlinePolicy:  opts.InlineEgress,
			InlineSecrets: opts.InlineSecrets,
		})
		if err != nil {
			return Sandbox{}, err
		}
		egressAtt = &att
	}

	vsockCID, err = m.cids.acquire()
	if err != nil {
		return Sandbox{}, err
	}

	mergedEnv := mergeStartEnv(opts.Env, egressAtt)

	startCfg := vmm.StartConfig{
		SandboxID:         string(id),
		WorkDir:           sbWorkDir,
		VCPUCount:         opts.VCPUCount,
		MemSizeMiB:        opts.MemSizeMiB,
		KernelImagePath:   opts.KernelImage,
		KernelBootArgs:    opts.KernelBootArgs,
		RootfsVhostSocket: blkSrv.SocketPath(),
		RootfsReadOnly:    readOnly,
		VsockCID:          vsockCID,
		VsockUDSPath:      vsockPath,
		AgentPort:         agentPort,
		Env:               mergedEnv,
	}
	if egressAtt != nil {
		startCfg.TapDeviceName = egressAtt.TapDeviceName
		startCfg.GuestMAC = egressAtt.GuestMAC
		startCfg.GuestIP = egressAtt.GuestIP
		startCfg.HostIP = egressAtt.HostIP
	}

	storagePrepareDur = time.Since(storageStart)
	storageDone = true

	vmmStart := time.Now()
	vmInst, err = m.vmmDriver.Start(ctx, startCfg)
	vmmBootDur = time.Since(vmmStart)
	if err != nil {
		return Sandbox{}, err
	}

	agentCli = agentproto.NewDialClient(func(dialCtx context.Context) (io.ReadWriteCloser, error) {
		return vmInst.DialGuest(dialCtx, agentPort)
	})
	if m.traceIDExtractor != nil {
		agentCli.SetTraceIDExtractor(m.traceIDExtractor)
	}
	agentStart := time.Now()
	_, err = agentCli.WaitReady(ctx, agentPollInterval)
	agentReadyDur = time.Since(agentStart)
	if err != nil {
		return Sandbox{}, err
	}

	bootReq := agentproto.BootstrapRequest{
		ExposedPorts: exposedPorts,
	}
	if egressAtt != nil && len(egressAtt.CACertPEM) > 0 {
		bootReq.CACertPEM = egressAtt.CACertPEM
	}
	bootStart := time.Now()
	bootResp, err := agentCli.Bootstrap(ctx, bootReq)
	bootstrapDur = time.Since(bootStart)
	if err != nil {
		return Sandbox{}, err
	}
	caCertPath := bootResp.CACertPath
	if len(bootReq.CACertPEM) > 0 && caCertPath == "" {
		caCertPath = defaultGuestCACertPath
	}

	if hasIngressRoute {
		if err := m.ingressStore.Register(ingressRoute); err != nil {
			return Sandbox{}, err
		}
		ingressRegistered = true
	}

	egressPolicyID := opts.EgressPolicyID
	if egressPolicyID == "" && egressAtt != nil {
		egressPolicyID = egressAtt.PolicyID
	}

	inst := &instance{
		id:                id,
		volumeID:          volID,
		branch:            branch,
		readOnly:          readOnly,
		vcpuCount:         opts.VCPUCount,
		memSizeMiB:        opts.MemSizeMiB,
		egressPolicyID:    egressPolicyID,
		workDir:           sbWorkDir,
		vhostSocket:       blkSrv.SocketPath(),
		vsockSocket:       vsockPath,
		vsockCID:          vsockCID,
		agentPort:         agentPort,
		caCertPath:        caCertPath,
		exposedPorts:      exposedPorts,
		exposedPortSet:    exposedPortSet,
		ingressLimiter:    newBWTokenBucket(m.ingressRateBytesPS),
		ingressRegistered: ingressRegistered,
		ingressSummary:    ingressSummary,
		ingressAuthSecret: ingressAuthSecret,
		egressAtt:         egressAtt,
		createdAt:         time.Now().UTC(),
		blk:               blk,
		blkServer:         blkSrv,
		vm:                vmInst,
		agent:             agentCli,
	}

	if m.queries != nil {
		if _, err := m.queries.InsertSandbox(ctx, insertSandboxParams(inst.info())); err != nil {
			if isUniqueViolation(err) {
				return Sandbox{}, fmt.Errorf("%w: %s", ErrAlreadyExists, id)
			}
			return Sandbox{}, fmt.Errorf("sandbox: persist metadata: %w", err)
		}
		dbInserted = true
	}

	hbCtx, hbCancel := context.WithCancel(context.Background())
	hbDone := make(chan struct{})
	go m.heartbeatLoop(hbCtx, hbDone, id, blk)
	inst.hbCancel = hbCancel
	inst.hbDone = hbDone

	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		hbCancel()
		<-hbDone
		return Sandbox{}, ErrClosed
	}
	m.sandboxes[id] = inst
	m.mu.Unlock()

	committed = true
	return inst.info(), nil
}

func isProtectedProxyEnvKey(key string) bool {
	switch strings.ToUpper(key) {
	case "HTTP_PROXY", "HTTPS_PROXY", "NO_PROXY":
		return true
	default:
		return false
	}
}

func isProtectedCAEnvKey(key string) bool {
	switch key {
	case "SSL_CERT_FILE", "NODE_EXTRA_CA_CERTS", "REQUESTS_CA_BUNDLE":
		return true
	default:
		return false
	}
}

func mergeStartEnv(userEnv map[string]string, egressAtt *egress.Attachment) map[string]string {
	merged := make(map[string]string, len(userEnv)+8)
	for k, v := range userEnv {
		if egressAtt != nil && isProtectedProxyEnvKey(k) {
			continue
		}
		merged[k] = v
	}
	if egressAtt != nil {
		for k, v := range egressAtt.Env {
			merged[k] = v
		}
		if len(egressAtt.CACertPEM) > 0 {
			merged["SSL_CERT_FILE"] = defaultGuestCACertPath
			merged["NODE_EXTRA_CA_CERTS"] = defaultGuestCACertPath
			merged["REQUESTS_CA_BUNDLE"] = defaultGuestCACertPath
		}
	}
	return merged
}

func mergeExecEnv(reqEnv []string, egressAtt *egress.Attachment, caCertPath string) []string {
	if egressAtt == nil {
		return reqEnv
	}
	hasCA := len(egressAtt.CACertPEM) > 0
	if hasCA && caCertPath == "" {
		caCertPath = defaultGuestCACertPath
	}

	out := make([]string, 0, len(reqEnv)+len(egressAtt.Env)+3)
	for _, kv := range reqEnv {
		key := kv
		if idx := strings.IndexByte(kv, '='); idx >= 0 {
			key = kv[:idx]
		}
		if isProtectedProxyEnvKey(key) {
			continue
		}
		if _, managed := egressAtt.Env[key]; managed {
			continue
		}
		if hasCA && isProtectedCAEnvKey(key) {
			continue
		}
		out = append(out, kv)
	}

	if len(egressAtt.Env) > 0 {
		keys := make([]string, 0, len(egressAtt.Env))
		for k := range egressAtt.Env {
			keys = append(keys, k)
		}
		slices.Sort(keys)
		for _, k := range keys {
			out = append(out, k+"="+egressAtt.Env[k])
		}
	}
	if hasCA {
		out = append(out,
			"SSL_CERT_FILE="+caCertPath,
			"NODE_EXTRA_CA_CERTS="+caCertPath,
			"REQUESTS_CA_BUNDLE="+caCertPath,
		)
	}
	return out
}

func (m *Manager) heartbeatLoop(ctx context.Context, done chan struct{}, id SandboxID, blk *volume.BlockMount) {
	defer close(done)
	if blk == nil {
		return
	}
	interval := m.leaseTTL / 3
	if interval < minHeartbeatInterval {
		interval = minHeartbeatInterval
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			hbCtx, cancel := context.WithTimeout(ctx, interval)
			if _, err := blk.Heartbeat(hbCtx, m.leaseTTL); err != nil && ctx.Err() == nil {
				m.log().Warn("sandbox.heartbeat_failed", "sandbox_id", string(id), "error", err)
			}
			cancel()
		}
	}
}

func (m *Manager) rollbackNewVolume(volID volume.VolumeID) {
	if volID == "" {
		return
	}
	cleanCtx, cancel := context.WithTimeout(context.Background(), cleanupTimeout)
	defer cancel()
	if err := m.volumes.DeleteVolume(cleanCtx, volID); err != nil {
		m.log().Warn("sandbox.rollback_volume_failed", "volume_id", string(volID), "error", err)
	}
}

func (m *Manager) lookupPersistedNotRunning(ctx context.Context, id SandboxID) error {
	if m.queries == nil || ctx == nil {
		return ErrNotFound
	}
	row, err := m.queries.GetSandbox(ctx, string(id))
	if err == nil {
		return fmt.Errorf("%w: sandbox %s is %s", ErrNotRunning, id, row.Status)
	}
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrNotFound
	}
	return err
}

func (m *Manager) getInstance(ctx context.Context, id SandboxID) (*instance, error) {
	if err := ValidateSandboxID(id); err != nil {
		return nil, err
	}
	m.mu.RLock()
	if m.closed {
		m.mu.RUnlock()
		return nil, ErrClosed
	}
	inst, ok := m.sandboxes[id]
	m.mu.RUnlock()
	if !ok {
		return nil, m.lookupPersistedNotRunning(ctx, id)
	}
	if inst == nil {
		return nil, ErrNotFound
	}
	return inst, nil
}

func (m *Manager) Get(ctx context.Context, id SandboxID) (Sandbox, error) {
	if ctx == nil {
		return Sandbox{}, ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return Sandbox{}, err
	}
	if err := ValidateSandboxID(id); err != nil {
		return Sandbox{}, err
	}

	m.mu.RLock()
	if m.closed {
		m.mu.RUnlock()
		return Sandbox{}, ErrClosed
	}
	inst, exists := m.sandboxes[id]
	m.mu.RUnlock()
	if exists {
		if inst == nil {
			return Sandbox{}, ErrNotFound
		}
		return inst.info(), nil
	}
	if m.queries == nil {
		return Sandbox{}, ErrNotFound
	}
	row, err := m.queries.GetSandbox(ctx, string(id))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return Sandbox{}, ErrNotFound
		}
		return Sandbox{}, err
	}
	return sandboxFromRow(row), nil
}

func (m *Manager) List(ctx context.Context) ([]Sandbox, error) {
	if ctx == nil {
		return nil, ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.mu.RLock()
	if m.closed {
		m.mu.RUnlock()
		return nil, ErrClosed
	}
	insts := make([]*instance, 0, len(m.sandboxes))
	for _, inst := range m.sandboxes {
		if inst != nil {
			insts = append(insts, inst)
		}
	}
	m.mu.RUnlock()

	out := make([]Sandbox, 0, len(insts))
	for _, inst := range insts {
		out = append(out, inst.info())
	}
	slices.SortFunc(out, func(a, b Sandbox) int {
		return cmp.Compare(a.ID, b.ID)
	})
	return out, nil
}

func (m *Manager) ListSandboxes(ctx context.Context, opts ListOptions) ([]Sandbox, error) {
	if ctx == nil {
		return nil, ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !opts.IncludeStopped || m.queries == nil {
		m.mu.RLock()
		if m.closed {
			m.mu.RUnlock()
			return nil, ErrClosed
		}
		insts := make([]*instance, 0, len(m.sandboxes))
		for _, inst := range m.sandboxes {
			if inst != nil {
				insts = append(insts, inst)
			}
		}
		m.mu.RUnlock()

		out := make([]Sandbox, 0, len(insts))
		for _, inst := range insts {
			out = append(out, inst.info())
		}
		sortSandboxesByCreatedDesc(out)
		return out, nil
	}

	m.mu.RLock()
	closed := m.closed
	m.mu.RUnlock()
	if closed {
		return nil, ErrClosed
	}

	rows, err := m.queries.ListSandboxes(ctx, true)
	if err != nil {
		return nil, err
	}

	m.mu.RLock()
	if m.closed {
		m.mu.RUnlock()
		return nil, ErrClosed
	}
	liveByID := make(map[SandboxID]Sandbox, len(m.sandboxes))
	for id, inst := range m.sandboxes {
		if inst != nil {
			liveByID[id] = inst.info()
		}
	}
	m.mu.RUnlock()

	out := make([]Sandbox, 0, len(rows)+len(liveByID))
	for _, row := range rows {
		id := SandboxID(row.ID)
		if liveSB, ok := liveByID[id]; ok {
			out = append(out, liveSB)
			delete(liveByID, id)
			continue
		}
		out = append(out, sandboxFromRow(row))
	}
	for _, liveSB := range liveByID {
		out = append(out, liveSB)
	}
	sortSandboxesByCreatedDesc(out)
	return out, nil
}

func (m *Manager) MintIngressToken(ctx context.Context, id SandboxID, ttl time.Duration) (IngressToken, error) {
	if ctx == nil {
		return IngressToken{}, ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return IngressToken{}, err
	}
	inst, err := m.getInstance(ctx, id)
	if err != nil {
		return IngressToken{}, err
	}

	inst.commitMu.Lock()
	destroyed := inst.destroyed
	inst.commitMu.Unlock()
	if destroyed {
		return IngressToken{}, ErrNotRunning
	}

	if len(inst.exposedPorts) == 0 || inst.ingressSummary == nil {
		return IngressToken{}, fmt.Errorf("%w: sandbox %s does not have ingress configured", ErrInvalidInput, id)
	}
	if inst.ingressSummary.Public {
		return IngressToken{}, fmt.Errorf("%w: sandbox %s ingress is public", ErrInvalidInput, id)
	}
	if len(inst.ingressAuthSecret) < ingress.MinAuthSecretBytes {
		return IngressToken{}, fmt.Errorf("%w: sandbox %s has no private ingress auth secret", ErrInvalidInput, id)
	}

	if ttl <= 0 {
		ttl = defaultIngressTokenTTL
	}
	now := time.Now().UTC()
	expiresAt := now.Add(ttl).Truncate(time.Second)
	if !expiresAt.After(now) {
		expiresAt = now.Truncate(time.Second).Add(time.Second)
	}

	tok, err := ingress.SignToken(inst.ingressAuthSecret, string(inst.id), expiresAt)
	if err != nil {
		return IngressToken{}, fmt.Errorf("%w: %w", ErrInvalidInput, err)
	}
	return IngressToken{
		Token:        tok,
		ExpiresAt:    expiresAt,
		SandboxID:    inst.id,
		ExposedPorts: slices.Clone(inst.exposedPorts),
	}, nil
}

func (m *Manager) BlockDevice(id SandboxID) (*volume.BlockMount, error) {
	inst, err := m.getInstance(nil, id)
	if err != nil {
		return nil, err
	}
	return inst.blk, nil
}

func (m *Manager) Exec(ctx context.Context, id SandboxID, req ExecRequest) (res ExecResponse, retErr error) {
	start := time.Now()
	defer func() {
		logCtx := nonNilContext(ctx)
		if retErr != nil {
			m.log().ErrorContext(logCtx, "sandbox.exec",
				"sandbox_id", string(id),
				"exit_code", res.ExitCode,
				"duration_ms", time.Since(start).Milliseconds(),
				"error", errString(retErr),
			)
			return
		}
		m.log().InfoContext(logCtx, "sandbox.exec",
			"sandbox_id", string(id),
			"exit_code", res.ExitCode,
			"duration_ms", time.Since(start).Milliseconds(),
			"error", "",
		)
	}()

	if ctx == nil {
		return ExecResponse{}, ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return ExecResponse{}, err
	}
	inst, err := m.getInstance(ctx, id)
	if err != nil {
		return ExecResponse{}, err
	}
	if inst.egressAtt != nil {
		req.Env = mergeExecEnv(req.Env, inst.egressAtt, inst.caCertPath)
	}
	return inst.agent.Exec(ctx, req)
}

func (m *Manager) DialIngress(ctx context.Context, id SandboxID, guestPort uint16) (net.Conn, error) {
	if ctx == nil {
		return nil, ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	inst, err := m.getInstance(ctx, id)
	if err != nil {
		return nil, err
	}
	inst.commitMu.Lock()
	destroyed := inst.destroyed
	inst.commitMu.Unlock()
	if destroyed {
		return nil, ErrNotRunning
	}

	if guestPort == 0 || uint32(guestPort) == agentproto.DefaultPort || uint32(guestPort) == inst.agentPort {
		return nil, fmt.Errorf("%w: port %d", ErrPortNotExposed, guestPort)
	}
	if _, ok := inst.exposedPortSet[guestPort]; !ok {
		return nil, fmt.Errorf("%w: port %d", ErrPortNotExposed, guestPort)
	}

	conn, err := inst.vm.DialGuest(ctx, agentproto.IngressPort)
	if err != nil {
		return nil, err
	}

	if err := handshakeIngressBridge(ctx, conn, guestPort); err != nil {
		_ = conn.Close()
		return nil, err
	}

	if inst.ingressLimiter != nil {
		return &rateLimitedConn{
			Conn:    conn,
			limiter: inst.ingressLimiter,
		}, nil
	}
	return conn, nil
}

func handshakeIngressBridge(ctx context.Context, conn net.Conn, guestPort uint16) error {
	deadline := time.Now().Add(ingressHandshakeTimeout)
	if dl, ok := ctx.Deadline(); ok && dl.Before(deadline) {
		deadline = dl
	}
	_ = conn.SetDeadline(deadline)

	stopWatch := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		select {
		case <-ctx.Done():
			_ = conn.SetDeadline(time.Now())
		case <-stopWatch:
		}
	}()
	defer func() {
		close(stopWatch)
		wg.Wait()
		_ = conn.SetDeadline(time.Time{})
	}()

	cmd := fmt.Sprintf("OPEN %d\n", guestPort)
	if _, err := io.WriteString(conn, cmd); err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return fmt.Errorf("%w: write open: %v", ErrIngressHandshake, err)
	}

	line, err := readLineExactBounded(conn, ingressHandshakeMaxLineBytes)
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return fmt.Errorf("%w: read response: %v", ErrIngressHandshake, err)
	}
	trimmed := strings.TrimRight(line, "\r\n")
	if trimmed != "OK" {
		return fmt.Errorf("%w: %q", ErrIngressHandshake, trimmed)
	}
	return nil
}

func readLineExactBounded(r io.Reader, limit int) (string, error) {
	var (
		b   [1]byte
		out []byte
	)
	for len(out) < limit {
		n, err := r.Read(b[:])
		if n > 0 {
			out = append(out, b[0])
			if b[0] == '\n' {
				return string(out), nil
			}
		}
		if err != nil {
			return string(out), err
		}
	}
	return string(out), errors.New("handshake line too long")
}

func (m *Manager) Commit(ctx context.Context, id SandboxID, opts CommitOptions) (res volume.Commit, retErr error) {
	start := time.Now()
	defer func() {
		logCtx := nonNilContext(ctx)
		if retErr != nil {
			m.log().ErrorContext(logCtx, "sandbox.commit",
				"sandbox_id", string(id),
				"commit_id", string(res.ID),
				"duration_ms", time.Since(start).Milliseconds(),
				"error", errString(retErr),
			)
			return
		}
		m.log().InfoContext(logCtx, "sandbox.commit",
			"sandbox_id", string(id),
			"commit_id", string(res.ID),
			"duration_ms", time.Since(start).Milliseconds(),
			"error", "",
		)
	}()

	if ctx == nil {
		return volume.Commit{}, ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return volume.Commit{}, err
	}
	inst, err := m.getInstance(ctx, id)
	if err != nil {
		return volume.Commit{}, err
	}
	if inst.readOnly {
		return volume.Commit{}, ErrReadOnly
	}

	inst.commitMu.Lock()
	defer inst.commitMu.Unlock()
	if inst.destroyed {
		return volume.Commit{}, ErrNotRunning
	}

	if _, err := inst.agent.Freeze(ctx, "/"); err != nil {
		return volume.Commit{}, err
	}
	snap, snapErr := inst.blk.Snapshot()

	thawCtx, thawCancel := context.WithTimeout(context.Background(), thawTimeout)
	_, thawErr := inst.agent.Thaw(thawCtx, "/")
	thawCancel()

	if snapErr != nil {
		return volume.Commit{}, snapErr
	}
	if thawErr != nil {
		_ = inst.blk.AbortSnapshot(snap)
		return volume.Commit{}, thawErr
	}

	commit, err := inst.blk.Commit(ctx, snap, volume.CommitOptions{
		ExpectedParent: inst.blk.BaseCommitID(),
		Message:        opts.Message,
		Author:         opts.Author,
	})
	if err != nil {
		_ = inst.blk.AbortSnapshot(snap)
		return commit, err
	}
	return commit, nil
}

func (m *Manager) Fork(ctx context.Context, id SandboxID, opts ForkOptions) (res Sandbox, retErr error) {
	start := time.Now()
	defer func() {
		logCtx := nonNilContext(ctx)
		if retErr != nil {
			m.log().ErrorContext(logCtx, "sandbox.fork",
				"sandbox_id", string(id),
				"child_sandbox_id", string(res.ID),
				"duration_ms", time.Since(start).Milliseconds(),
				"error", errString(retErr),
			)
			return
		}
		m.log().InfoContext(logCtx, "sandbox.fork",
			"sandbox_id", string(id),
			"child_sandbox_id", string(res.ID),
			"duration_ms", time.Since(start).Milliseconds(),
			"error", "",
		)
	}()

	if ctx == nil {
		return Sandbox{}, ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return Sandbox{}, err
	}
	if err := volume.ValidateRefName(opts.NewBranch); err != nil {
		return Sandbox{}, fmt.Errorf("%w: %v", ErrInvalidInput, err)
	}
	inst, err := m.getInstance(ctx, id)
	if err != nil {
		return Sandbox{}, err
	}

	var fromRef string
	if opts.CommitBeforeFork {
		commit, err := m.Commit(ctx, id, opts.CommitOptions)
		if err != nil {
			return Sandbox{}, err
		}
		readyCommit, err := m.volumes.WaitCommitReady(ctx, inst.volumeID, commit.ID)
		if err != nil {
			return Sandbox{}, err
		}
		fromRef = string(readyCommit.ID)
	} else {
		headCommit, err := m.volumes.ResolveRef(ctx, inst.volumeID, inst.branch)
		if err != nil {
			return Sandbox{}, err
		}
		switch headCommit.Status {
		case volume.CommitStatusProcessing:
			return Sandbox{}, fmt.Errorf("%w: commit %s is processing", volume.ErrCommitNotReady, headCommit.ID)
		case volume.CommitStatusFailed:
			if headCommit.StatusError != "" {
				return Sandbox{}, fmt.Errorf("%w: %s", volume.ErrCommitFailed, headCommit.StatusError)
			}
			return Sandbox{}, volume.ErrCommitFailed
		case volume.CommitStatusSuccess:
			fromRef = string(headCommit.ID)
		default:
			return Sandbox{}, fmt.Errorf("%w: unexpected commit status %q", volume.ErrCommitNotReady, headCommit.Status)
		}
	}

	if _, err := m.volumes.CreateBranch(ctx, inst.volumeID, opts.NewBranch, fromRef); err != nil {
		return Sandbox{}, err
	}

	child, err := m.Create(ctx, CreateOptions{
		ID: opts.SandboxID,
		Existing: &ExistingVolumeSpec{
			VolumeID: inst.volumeID,
			Branch:   opts.NewBranch,
			ReadOnly: opts.ReadOnly,
		},
		EgressPolicyID: opts.EgressPolicyID,
		InlineEgress:   opts.InlineEgress,
		InlineSecrets:  opts.InlineSecrets,
		VCPUCount:      opts.VCPUCount,
		MemSizeMiB:     opts.MemSizeMiB,
		KernelImage:    opts.KernelImage,
		KernelBootArgs: opts.KernelBootArgs,
		AgentPort:      opts.AgentPort,
		ExposedPorts:   opts.ExposedPorts,
		Ingress:        opts.Ingress,
		Env:            opts.Env,
	})
	if err != nil {
		cleanCtx, cancel := context.WithTimeout(context.Background(), cleanupTimeout)
		if delErr := m.volumes.DeleteBranch(cleanCtx, inst.volumeID, opts.NewBranch); delErr != nil {
			m.log().Warn("sandbox.fork_rollback_branch_failed", "sandbox_id", string(id), "volume_id", string(inst.volumeID), "branch", opts.NewBranch, "error", delErr)
		}
		cancel()
		return Sandbox{}, err
	}
	return child, nil
}

func (m *Manager) Destroy(ctx context.Context, id SandboxID) (retErr error) {
	start := time.Now()
	defer func() {
		logCtx := nonNilContext(ctx)
		if retErr != nil {
			m.log().ErrorContext(logCtx, "sandbox.destroy",
				"sandbox_id", string(id),
				"duration_ms", time.Since(start).Milliseconds(),
				"error", errString(retErr),
			)
			return
		}
		m.log().InfoContext(logCtx, "sandbox.destroy",
			"sandbox_id", string(id),
			"duration_ms", time.Since(start).Milliseconds(),
			"error", "",
		)
	}()

	if ctx == nil {
		return ErrNilContext
	}
	if err := ValidateSandboxID(id); err != nil {
		return err
	}

	m.mu.Lock()
	inst, ok := m.sandboxes[id]
	if !ok {
		m.mu.Unlock()
		return m.lookupPersistedNotRunning(ctx, id)
	}
	if inst == nil {
		m.mu.Unlock()
		return ErrNotFound
	}
	delete(m.sandboxes, id)
	m.mu.Unlock()

	return m.teardownInstance(ctx, inst)
}

func (m *Manager) teardownInstance(ctx context.Context, inst *instance) error {
	stoppedAt := time.Now().UTC()
	inst.commitMu.Lock()
	if inst.destroyed {
		inst.commitMu.Unlock()
		return nil
	}
	inst.destroyed = true
	inst.stoppedAt = stoppedAt
	inst.commitMu.Unlock()

	if inst.ingressRegistered && m.ingressStore != nil {
		m.ingressStore.Unregister(string(inst.id))
	}

	cleanCtx, cancel := context.WithTimeout(context.Background(), cleanupTimeout)
	defer cancel()
	stopCtx := ctx
	if stopCtx.Err() != nil {
		stopCtx = cleanCtx
	}

	var firstErr error
	recordErr := func(err error) {
		if err != nil && firstErr == nil {
			firstErr = err
		}
	}

	if !inst.readOnly && inst.agent != nil {
		freezeCtx, freezeCancel := context.WithTimeout(stopCtx, thawTimeout)
		_, _ = inst.agent.Freeze(freezeCtx, "/")
		freezeCancel()
	}
	if inst.agent != nil {
		recordErr(inst.agent.Close())
	}
	if inst.vm != nil {
		recordErr(inst.vm.Stop(stopCtx))
	}
	if inst.blkServer != nil {
		recordErr(inst.blkServer.Close())
	}
	if m.egressMgr != nil && inst.egressAtt != nil {
		recordErr(m.egressMgr.Detach(cleanCtx, string(inst.id)))
	}
	if inst.hbCancel != nil {
		inst.hbCancel()
		<-inst.hbDone
	}
	if inst.blk != nil {
		recordErr(inst.blk.Close(cleanCtx))
	}
	if inst.workDir != "" {
		recordErr(os.RemoveAll(inst.workDir))
	}
	if inst.vhostSocket != "" {
		_ = os.Remove(inst.vhostSocket)
	}
	if inst.vsockSocket != "" {
		_ = os.Remove(inst.vsockSocket)
	}
	if inst.vsockCID >= 3 && m.cids != nil {
		m.cids.release(inst.vsockCID)
	}
	if m.queries != nil {
		if _, err := m.queries.MarkSandboxStopped(cleanCtx, sqlcgen.MarkSandboxStoppedParams{
			ID:          string(inst.id),
			StoppedAtNs: stoppedAt.UnixNano(),
		}); err != nil {
			recordErr(err)
		}
	}
	return firstErr
}

func shortUDSPath(workDir string, id SandboxID, suffix string) (string, error) {
	cand := filepath.Join(workDir, suffix+".sock")
	if len(cand) >= maxUDSPathLen {
		return "", fmt.Errorf("%w: unix socket path %q length %d >= %d", ErrInvalidInput, cand, len(cand), maxUDSPathLen)
	}
	return cand, nil
}

func (m *Manager) Close() error {
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return nil
	}
	m.closed = true
	insts := make([]*instance, 0, len(m.sandboxes))
	for id, inst := range m.sandboxes {
		if inst != nil {
			insts = append(insts, inst)
		}
		delete(m.sandboxes, id)
	}
	m.mu.Unlock()

	var firstErr error
	ctx, cancel := context.WithTimeout(context.Background(), cleanupTimeout)
	defer cancel()
	for _, inst := range insts {
		if err := m.teardownInstance(ctx, inst); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}
