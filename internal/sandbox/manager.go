package sandbox

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/starsrc/bowl/internal/egress"
	"github.com/starsrc/bowl/internal/layer"
	"github.com/starsrc/bowl/internal/layercache"
	"github.com/starsrc/bowl/internal/layercache/ext4meta"
	"github.com/starsrc/bowl/internal/sandbox/agentproto"
	"github.com/starsrc/bowl/internal/sandbox/ext4blk"
	"github.com/starsrc/bowl/internal/sandbox/vhostblk"
	"github.com/starsrc/bowl/internal/sandbox/vmm"
	"github.com/starsrc/bowl/internal/volume"
)

const (
	cleanupTimeout       = 10 * time.Second
	thawTimeout          = 5 * time.Second
	agentPollInterval    = 20 * time.Millisecond
	minHeartbeatInterval = 20 * time.Millisecond
)

type instance struct {
	id          SandboxID
	volumeID    volume.VolumeID
	branch      string
	mountID     volume.MountID
	readOnly    bool
	workDir     string
	vhostSocket string
	vsockSocket string
	egressAtt   *egress.Attachment
	createdAt   time.Time

	sharedImg *ext4blk.SharedImage
	cow       *ext4blk.CoWDevice
	blkServer vhostblk.Server
	vm        vmm.VM
	agent     *agentproto.Client

	hbCancel context.CancelFunc
	hbDone   chan struct{}

	commitMu     sync.Mutex
	baseCommitID volume.CommitID
	baseLayerID  layer.LayerID
	lastManifest *ext4meta.BaseManifest
	destroyed    bool
}

func (inst *instance) info() Sandbox {
	inst.commitMu.Lock()
	baseCommitID := inst.baseCommitID
	baseLayerID := inst.baseLayerID
	destroyed := inst.destroyed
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

	return Sandbox{
		ID:           inst.id,
		Status:       status,
		VolumeID:     inst.volumeID,
		Branch:       inst.branch,
		BaseCommitID: baseCommitID,
		BaseLayerID:  baseLayerID,
		MountID:      inst.mountID,
		ReadOnly:     inst.readOnly,
		WorkDir:      inst.workDir,
		VhostSocket:  inst.vhostSocket,
		Egress:       egressCopy,
		CreatedAt:    inst.createdAt,
	}
}

type Manager struct {
	volumes     volume.Store
	layerCache  layercache.Store
	egressMgr   egress.Manager
	vmmDriver   vmm.Driver
	blockServer vhostblk.Driver
	images      ImageResolver
	workDir     string
	leaseTTL    time.Duration
	imgCache    *ext4blk.ImageCache
	nextCID     atomic.Uint32

	mu        sync.RWMutex
	closed    bool
	sandboxes map[SandboxID]*instance
}

func NewManager(opts Options) (*Manager, error) {
	if opts.Volumes == nil {
		return nil, fmt.Errorf("%w: Volumes must not be nil", ErrInvalidInput)
	}
	if opts.LayerCache == nil {
		return nil, fmt.Errorf("%w: LayerCache must not be nil", ErrInvalidInput)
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
	if opts.MaxCachedImages < 0 {
		return nil, fmt.Errorf("%w: MaxCachedImages must not be negative", ErrInvalidInput)
	}

	leaseTTL := opts.LeaseTTL
	if leaseTTL == 0 {
		leaseTTL = volume.DefaultMountTTL
	}
	maxCached := opts.MaxCachedImages
	if maxCached == 0 {
		maxCached = ext4blk.DefaultMaxIdleImages
	}

	if err := os.MkdirAll(filepath.Join(opts.WorkDir, "sandboxes"), 0o755); err != nil {
		return nil, err
	}
	imgCache, err := ext4blk.NewImageCache(filepath.Join(opts.WorkDir, "image-cache"), maxCached)
	if err != nil {
		return nil, err
	}

	return &Manager{
		volumes:     opts.Volumes,
		layerCache:  opts.LayerCache,
		egressMgr:   opts.Egress,
		vmmDriver:   opts.VMM,
		blockServer: opts.BlockServer,
		images:      opts.Images,
		workDir:     opts.WorkDir,
		leaseTTL:    leaseTTL,
		imgCache:    imgCache,
		sandboxes:   make(map[SandboxID]*instance),
	}, nil
}

func (m *Manager) Create(ctx context.Context, opts CreateOptions) (Sandbox, error) {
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

	var id SandboxID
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

	var (
		volID        volume.VolumeID
		branch       string
		readOnly     bool
		createdVolID volume.VolumeID
	)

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
		mountID   volume.MountID
		sharedImg *ext4blk.SharedImage
		cowDev    *ext4blk.CoWDevice
		blkSrv    vhostblk.Server
		egressAtt *egress.Attachment
		vmInst    vmm.VM
		agentCli  *agentproto.Client
		sbWorkDir string
		vhostSock string
		vsockPath string
	)
	defer func() {
		if committed {
			return
		}
		cleanCtx, cancel := context.WithTimeout(context.Background(), cleanupTimeout)
		defer cancel()
		if agentCli != nil {
			_ = agentCli.Close()
		}
		if vmInst != nil {
			_ = vmInst.Stop(cleanCtx)
		}
		if blkSrv != nil {
			_ = blkSrv.Close()
		}
		if egressAtt != nil && m.egressMgr != nil {
			_ = m.egressMgr.Detach(cleanCtx, string(id))
		}
		if cowDev != nil {
			_ = cowDev.Close()
		}
		if sharedImg != nil {
			_ = sharedImg.Release()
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
		if mountID != "" {
			_ = m.volumes.ReleaseMount(cleanCtx, mountID)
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
	mount, err := m.volumes.AcquireMount(ctx, volume.AcquireMountOptions{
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
	mountID = mount.ID

	sharedImg, err = m.imgCache.Acquire(ctx, mount.LayerID, func(loadCtx context.Context) (*ext4meta.Bundle, error) {
		return m.layerCache.LoadExt4Meta(loadCtx, mount.LayerID)
	}, m.volumes)
	if err != nil {
		return Sandbox{}, err
	}

	sbWorkDir = filepath.Join(m.workDir, "sandboxes", string(id))
	if err := os.MkdirAll(sbWorkDir, 0o755); err != nil {
		return Sandbox{}, err
	}

	cowDev, err = ext4blk.NewCoWDevice(sharedImg, filepath.Join(sbWorkDir, "cow"), string(id), readOnly)
	if err != nil {
		return Sandbox{}, err
	}

	vhostSock = shortUDSPath(sbWorkDir, id, "blk")
	vsockPath = shortUDSPath(sbWorkDir, id, "vsock")
	blkSrv, err = m.blockServer.Serve(ctx, vhostSock, cowDev)
	if err != nil {
		return Sandbox{}, err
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

	mergedEnv := make(map[string]string)
	if egressAtt != nil {
		for k, v := range egressAtt.Env {
			mergedEnv[k] = v
		}
	}
	for k, v := range opts.Env {
		mergedEnv[k] = v
	}

	agentPort := opts.AgentPort
	if agentPort == 0 {
		agentPort = agentproto.DefaultPort
	}
	startCfg := vmm.StartConfig{
		SandboxID:         string(id),
		WorkDir:           sbWorkDir,
		VCPUCount:         opts.VCPUCount,
		MemSizeMiB:        opts.MemSizeMiB,
		KernelImagePath:   opts.KernelImage,
		KernelBootArgs:    opts.KernelBootArgs,
		RootfsVhostSocket: blkSrv.SocketPath(),
		RootfsReadOnly:    readOnly,
		VsockCID:          m.nextCID.Add(1) + 2,
		VsockUDSPath:      vsockPath,
		AgentPort:         agentPort,
		Env:               mergedEnv,
	}
	if egressAtt != nil {
		startCfg.TapDeviceName = egressAtt.TapDeviceName
		startCfg.GuestMAC = egressAtt.GuestMAC
	}

	vmInst, err = m.vmmDriver.Start(ctx, startCfg)
	if err != nil {
		return Sandbox{}, err
	}

	agentCli = agentproto.NewDialClient(func(dialCtx context.Context) (io.ReadWriteCloser, error) {
		return vmInst.DialGuest(dialCtx, agentPort)
	})
	if _, err := agentCli.WaitReady(ctx, agentPollInterval); err != nil {
		return Sandbox{}, err
	}

	hbCtx, hbCancel := context.WithCancel(context.Background())
	hbDone := make(chan struct{})
	go m.heartbeatLoop(hbCtx, hbDone, mount.ID)

	inst := &instance{
		id:           id,
		volumeID:     volID,
		branch:       branch,
		mountID:      mount.ID,
		readOnly:     readOnly,
		workDir:      sbWorkDir,
		vhostSocket:  blkSrv.SocketPath(),
		vsockSocket:  vsockPath,
		egressAtt:    egressAtt,
		createdAt:    time.Now().UTC(),
		sharedImg:    sharedImg,
		cow:          cowDev,
		blkServer:    blkSrv,
		vm:           vmInst,
		agent:        agentCli,
		hbCancel:     hbCancel,
		hbDone:       hbDone,
		baseCommitID: mount.CommitID,
		baseLayerID:  mount.LayerID,
		lastManifest: sharedImg.BaseManifest(),
	}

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

func (m *Manager) heartbeatLoop(ctx context.Context, done chan struct{}, mountID volume.MountID) {
	defer close(done)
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
			_, _ = m.volumes.HeartbeatMount(hbCtx, mountID, m.leaseTTL)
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
	_ = m.volumes.DeleteVolume(cleanCtx, volID)
}

func (m *Manager) getInstance(id SandboxID) (*instance, error) {
	if err := ValidateSandboxID(id); err != nil {
		return nil, err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.closed {
		return nil, ErrClosed
	}
	inst, ok := m.sandboxes[id]
	if !ok || inst == nil {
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
	inst, err := m.getInstance(id)
	if err != nil {
		return Sandbox{}, err
	}
	return inst.info(), nil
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

func (m *Manager) BlockDevice(id SandboxID) (*ext4blk.CoWDevice, error) {
	inst, err := m.getInstance(id)
	if err != nil {
		return nil, err
	}
	return inst.cow, nil
}

func (m *Manager) Exec(ctx context.Context, id SandboxID, req ExecRequest) (ExecResponse, error) {
	if ctx == nil {
		return ExecResponse{}, ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return ExecResponse{}, err
	}
	inst, err := m.getInstance(id)
	if err != nil {
		return ExecResponse{}, err
	}
	return inst.agent.Exec(ctx, req)
}

func (m *Manager) Commit(ctx context.Context, id SandboxID, opts CommitOptions) (volume.Commit, error) {
	if ctx == nil {
		return volume.Commit{}, ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return volume.Commit{}, err
	}
	inst, err := m.getInstance(id)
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
	snap, snapErr := inst.cow.Snapshot()

	thawCtx, thawCancel := context.WithTimeout(context.Background(), thawTimeout)
	_, thawErr := inst.agent.Thaw(thawCtx, "/")
	thawCancel()

	if snapErr != nil {
		return volume.Commit{}, snapErr
	}
	if thawErr != nil {
		_ = inst.cow.AbortSnapshot(snap)
		return volume.Commit{}, thawErr
	}

	upper, err := m.volumes.OpenUpper(ctx, inst.volumeID, string(inst.baseCommitID))
	if err != nil {
		_ = inst.cow.AbortSnapshot(snap)
		return volume.Commit{}, err
	}

	nextManifest, err := ext4blk.ReplayDiffToUpper(ctx, upper, inst.lastManifest, snap)
	if err != nil {
		closeCtx, closeCancel := context.WithTimeout(context.Background(), cleanupTimeout)
		_ = upper.Close(closeCtx)
		closeCancel()
		_ = inst.cow.AbortSnapshot(snap)
		return volume.Commit{}, err
	}

	commit, err := m.volumes.Commit(ctx, inst.volumeID, inst.branch, upper, volume.CommitOptions{
		ExpectedParent: inst.baseCommitID,
		Message:        opts.Message,
		Author:         opts.Author,
	})
	if err != nil {
		closeCtx, closeCancel := context.WithTimeout(context.Background(), cleanupTimeout)
		_ = upper.Close(closeCtx)
		closeCancel()
		_ = inst.cow.AbortSnapshot(snap)
		return volume.Commit{}, err
	}

	if err := inst.cow.CommitSnapshot(snap); err != nil {
		return commit, err
	}
	inst.baseCommitID = commit.ID
	inst.baseLayerID = commit.LayerID
	inst.lastManifest = nextManifest
	return commit, nil
}

func (m *Manager) Fork(ctx context.Context, id SandboxID, opts ForkOptions) (Sandbox, error) {
	if ctx == nil {
		return Sandbox{}, ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return Sandbox{}, err
	}
	if err := volume.ValidateRefName(opts.NewBranch); err != nil {
		return Sandbox{}, fmt.Errorf("%w: %v", ErrInvalidInput, err)
	}
	inst, err := m.getInstance(id)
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
		Env:            opts.Env,
	})
	if err != nil {
		cleanCtx, cancel := context.WithTimeout(context.Background(), cleanupTimeout)
		_ = m.volumes.DeleteBranch(cleanCtx, inst.volumeID, opts.NewBranch)
		cancel()
		return Sandbox{}, err
	}
	return child, nil
}

func (m *Manager) Destroy(ctx context.Context, id SandboxID) error {
	if ctx == nil {
		return ErrNilContext
	}
	if err := ValidateSandboxID(id); err != nil {
		return err
	}

	m.mu.Lock()
	inst, ok := m.sandboxes[id]
	if !ok || inst == nil {
		m.mu.Unlock()
		return ErrNotFound
	}
	delete(m.sandboxes, id)
	m.mu.Unlock()

	return m.teardownInstance(ctx, inst)
}

func (m *Manager) teardownInstance(ctx context.Context, inst *instance) error {
	inst.commitMu.Lock()
	if inst.destroyed {
		inst.commitMu.Unlock()
		return nil
	}
	inst.destroyed = true
	inst.commitMu.Unlock()

	if inst.hbCancel != nil {
		inst.hbCancel()
		<-inst.hbDone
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
	if inst.cow != nil {
		recordErr(inst.cow.Close())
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
	if inst.sharedImg != nil {
		recordErr(inst.sharedImg.Release())
	}
	if inst.mountID != "" {
		recordErr(m.volumes.ReleaseMount(cleanCtx, inst.mountID))
	}
	return firstErr
}

func shortUDSPath(workDir string, id SandboxID, suffix string) string {
	cand := filepath.Join(workDir, suffix+".sock")
	if len(cand) < 100 {
		return cand
	}
	sum := sha256.Sum256([]byte(workDir + "\x00" + string(id) + "\x00" + suffix))
	return filepath.Join(os.TempDir(), fmt.Sprintf("bowl-%s-%s.sock", suffix, hex.EncodeToString(sum[:8])))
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
	if err := m.imgCache.Close(); err != nil && firstErr == nil {
		firstErr = err
	}
	return firstErr
}
