package sandbox_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/starsrc/bowl/internal/layer"
	"github.com/starsrc/bowl/internal/objectstore"
	"github.com/starsrc/bowl/internal/objectstore/pgtest"
	"github.com/starsrc/bowl/internal/sandbox"
	"github.com/starsrc/bowl/internal/sandbox/agentproto"
	"github.com/starsrc/bowl/internal/sandbox/egress"
	"github.com/starsrc/bowl/internal/sandbox/ingress"
	"github.com/starsrc/bowl/internal/sandbox/vhostblk"
	"github.com/starsrc/bowl/internal/sandbox/vmm"
	"github.com/starsrc/bowl/internal/volume"
	"github.com/starsrc/bowl/internal/volume/ext4blk"
)

type faultableObjectStore struct {
	objectstore.Store
	mu      sync.Mutex
	failAll bool
	failErr error
}

func (f *faultableObjectStore) SetFailAll(err error) {
	f.mu.Lock()
	f.failAll = err != nil
	f.failErr = err
	f.mu.Unlock()
}

func (f *faultableObjectStore) Put(ctx context.Context, payload io.Reader) ([]objectstore.Extent, error) {
	f.mu.Lock()
	if f.failAll && f.failErr != nil {
		err := f.failErr
		f.mu.Unlock()
		return nil, err
	}
	f.mu.Unlock()
	return f.Store.Put(ctx, payload)
}

type failingVMMDriver struct {
	vmm.Driver
	failNext atomic.Bool
}

func (d *failingVMMDriver) Start(ctx context.Context, cfg vmm.StartConfig) (vmm.VM, error) {
	if d.failNext.Swap(false) {
		return nil, errors.New("simulated vmm start failure")
	}
	return d.Driver.Start(ctx, cfg)
}

type staticResolver struct {
	records map[string][]netip.Addr
}

func (r *staticResolver) LookupNetIP(_ context.Context, _, host string) ([]netip.Addr, error) {
	if ips, ok := r.records[host]; ok {
		return ips, nil
	}
	return nil, fmt.Errorf("unknown host %s", host)
}

type sandboxTestOutbox struct {
	seq atomic.Int64

	mu       sync.Mutex
	volumes  volume.Store
	specs    map[string]volume.CommitCacheSpec
	cacheQ   []volume.CommitCacheSpec
	reclaimQ []layer.LayerID
	running  bool
	closed   bool
	wakeCh   chan struct{}
	doneCh   chan struct{}
}

func newSandboxTestOutbox() *sandboxTestOutbox {
	o := &sandboxTestOutbox{
		specs:  make(map[string]volume.CommitCacheSpec),
		wakeCh: make(chan struct{}, 1),
		doneCh: make(chan struct{}),
	}
	go o.loop()
	return o
}

func (o *sandboxTestOutbox) attach(volumes volume.Store) {
	o.mu.Lock()
	o.volumes = volumes
	o.mu.Unlock()
	o.wake()
}

func (o *sandboxTestOutbox) wake() {
	select {
	case o.wakeCh <- struct{}{}:
	default:
	}
}

func (o *sandboxTestOutbox) start() {
	o.mu.Lock()
	o.running = true
	o.mu.Unlock()
	o.wake()
}

func (o *sandboxTestOutbox) stop() {
	o.mu.Lock()
	o.running = false
	o.mu.Unlock()
}

func (o *sandboxTestOutbox) close() {
	o.mu.Lock()
	if o.closed {
		o.mu.Unlock()
		return
	}
	o.closed = true
	o.running = false
	o.mu.Unlock()
	o.wake()
	<-o.doneCh
}

func (o *sandboxTestOutbox) buildCount() int {
	o.mu.Lock()
	defer o.mu.Unlock()
	return len(o.specs)
}

func (o *sandboxTestOutbox) requeue(jobID string) error {
	o.mu.Lock()
	spec, ok := o.specs[jobID]
	if !ok {
		o.mu.Unlock()
		return volume.ErrNotFound
	}
	o.cacheQ = append(o.cacheQ, spec)
	o.mu.Unlock()
	o.wake()
	return nil
}

func (o *sandboxTestOutbox) OnCommitCreatedTx(_ context.Context, _ pgx.Tx, spec volume.CommitCacheSpec) (string, error) {
	id := fmt.Sprintf("sb-job-%d", o.seq.Add(1))
	o.mu.Lock()
	o.specs[id] = spec
	o.cacheQ = append(o.cacheQ, spec)
	o.mu.Unlock()
	o.wake()
	return id, nil
}

func (o *sandboxTestOutbox) OnLayersUnreferencedTx(_ context.Context, _ pgx.Tx, targets []volume.ReclaimTarget) error {
	o.mu.Lock()
	for _, target := range targets {
		if target.LayerID != "" {
			o.reclaimQ = append(o.reclaimQ, target.LayerID)
		}
	}
	o.mu.Unlock()
	o.wake()
	return nil
}

func (o *sandboxTestOutbox) OnLayerOrphaned(_ context.Context, layerID layer.LayerID) {
	if layerID == "" {
		return
	}
	o.mu.Lock()
	o.reclaimQ = append(o.reclaimQ, layerID)
	o.mu.Unlock()
	o.wake()
}

func (o *sandboxTestOutbox) loop() {
	defer close(o.doneCh)
	for {
		o.mu.Lock()
		if o.closed {
			o.mu.Unlock()
			return
		}
		if !o.running || o.volumes == nil {
			o.mu.Unlock()
			<-o.wakeCh
			continue
		}
		volumes := o.volumes
		if len(o.cacheQ) > 0 {
			spec := o.cacheQ[0]
			o.cacheQ = o.cacheQ[1:]
			o.mu.Unlock()
			o.runCacheSpec(volumes, spec)
			continue
		}
		if len(o.reclaimQ) > 0 {
			layerID := o.reclaimQ[0]
			o.reclaimQ = o.reclaimQ[1:]
			o.mu.Unlock()
			_ = volumes.ReclaimLayer(context.Background(), layerID)
			continue
		}
		o.mu.Unlock()
		<-o.wakeCh
	}
}

func (o *sandboxTestOutbox) runCacheSpec(volumes volume.Store, spec volume.CommitCacheSpec) {
	ctx := context.Background()
	_, err := volumes.BuildLayerCache(ctx, volume.LayerCacheBuildRequest{
		LayerID:       spec.LayerID,
		ParentLayerID: spec.ParentLayerID,
		DiskSizeBytes: spec.DiskSizeBytes,
	})
	if err != nil {
		if errors.Is(err, layer.ErrNotFound) {
			_ = volumes.ReclaimLayer(ctx, spec.LayerID)
			return
		}
		for range 20 {
			merr := volumes.MarkCommitFailed(ctx, spec.VolumeID, spec.CommitID, err.Error())
			if merr == nil || !errors.Is(merr, volume.ErrNotFound) {
				return
			}
			time.Sleep(5 * time.Millisecond)
		}
		return
	}
	for range 20 {
		merr := volumes.MarkCommitReady(ctx, spec.VolumeID, spec.CommitID)
		if merr == nil || !errors.Is(merr, volume.ErrNotFound) {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
}

type sandboxTestEnv struct {
	pool         *pgxpool.Pool
	objects      objectstore.Store
	layers       layer.Store
	outbox       *sandboxTestOutbox
	cache        *faultableObjectStore
	volumes      volume.Store
	blockDataDir string
	egressMgr    egress.Manager
	mockVMM      *vmm.MockDriver
	vmmDriver    *failingVMMDriver
	blkDriver    vhostblk.Driver
	mgr          *sandbox.Manager
	baseLayer    layer.LayerID
	baseUsage    volume.Usage
}

func (e *sandboxTestEnv) countBuildCacheTasks(t *testing.T) int {
	t.Helper()
	return e.outbox.buildCount()
}

func (e *sandboxTestEnv) retryCommitCache(ctx context.Context, volID volume.VolumeID, commitID volume.CommitID) (volume.Commit, error) {
	return e.volumes.ResetCommitForRetry(ctx, volID, commitID, false, func(_ context.Context, _ pgx.Tx, c volume.Commit) error {
		return e.outbox.requeue(c.CacheTaskID)
	})
}

func (e *sandboxTestEnv) branchDeltaDir(volID volume.VolumeID, branch string) string {
	sum := sha256.Sum256([]byte(branch))
	return filepath.Join(e.blockDataDir, "branch-deltas", string(volID), hex.EncodeToString(sum[:])[:16])
}

func setupSandboxEnv(t *testing.T, startRunner bool, egressOpts *egress.ManagerOptions) *sandboxTestEnv {
	t.Helper()
	ctx := context.Background()
	pool := pgtest.OpenPool(t)

	objects, err := objectstore.New(ctx, objectstore.Options{
		DataDir: filepath.Join(t.TempDir(), "objects"),
	})
	if err != nil {
		t.Fatalf("objectstore.New: %v", err)
	}

	layers, err := layer.New(ctx, layer.Options{
		DB:      pool,
		Objects: objects,
	})
	if err != nil {
		t.Fatalf("layer.New: %v", err)
	}

	outbox := newSandboxTestOutbox()

	cache := &faultableObjectStore{Store: objects}

	blockDataDir := filepath.Join(t.TempDir(), "volume-block")
	volumes, err := volume.New(ctx, volume.Options{
		DB:                    pool,
		Layers:                layers,
		Objects:               cache,
		Outbox:                outbox,
		BlockDataDir:          blockDataDir,
		MaxCachedImages:       8,
		DefaultVolumeMaxBytes: 128 << 20,
	})
	if err != nil {
		outbox.close()
		t.Fatalf("volume.New: %v", err)
	}
	outbox.attach(volumes)
	t.Cleanup(func() {
		outbox.close()
		_ = volumes.Close()
	})

	var egMgr egress.Manager
	if egressOpts != nil {
		opts := *egressOpts
		opts.DB = pool
		egMgr, err = egress.NewManager(ctx, opts)
		if err != nil {
			t.Fatalf("egress.NewManager: %v", err)
		}
		t.Cleanup(func() { _ = egMgr.Close() })
	}

	lm, err := layers.Create(ctx)
	if err != nil {
		t.Fatalf("create base image layer: %v", err)
	}
	etcDir, err := layers.Mkdir(ctx, lm.ID, layer.RootIno, "etc", layer.CreateMeta{Mode: 0o755})
	if err != nil {
		t.Fatalf("mkdir /etc: %v", err)
	}
	osRel, err := layers.CreateFile(ctx, lm.ID, etcDir.Ino, "os-release", layer.CreateMeta{Mode: 0o644})
	if err != nil {
		t.Fatalf("create /etc/os-release: %v", err)
	}
	osRelData := []byte("NAME=BowlLinux\nVERSION=8\n")
	if _, err := layers.WriteAt(ctx, lm.ID, osRel.Ino, osRelData, 0); err != nil {
		t.Fatalf("write /etc/os-release: %v", err)
	}
	if _, err := layers.Seal(ctx, lm.ID); err != nil {
		t.Fatalf("seal base image layer: %v", err)
	}

	mockVMM := vmm.NewMockDriver(vmm.MockHooks{
		OnExec: func(ctx context.Context, vm *vmm.MockVM, req agentproto.ExecRequest) (agentproto.ExecResponse, error) {
			return agentproto.ExecResponse{
				ExitCode: 0,
				Stdout:   []byte(req.Command + ":" + strings.Join(req.Args, ",")),
			}, nil
		},
	})
	failDriver := &failingVMMDriver{Driver: mockVMM}
	blkDriver := vhostblk.NewDriver()

	resolver := sandbox.ImageResolverFunc(func(ctx context.Context, imageRef string) (volume.RootfsSource, error) {
		if imageRef == "bad/image:missing" {
			return volume.RootfsSource{}, errors.New("image not found")
		}
		return volume.RootfsSource{
			ImageRef:    imageRef,
			BaseLayerID: lm.ID,
			BaseUsage: volume.Usage{
				Bytes: int64(len(osRelData)),
				Files: 2,
			},
		}, nil
	})

	workDir, err := os.MkdirTemp("/tmp", "bowl-sb-*")
	if err != nil {
		t.Fatalf("MkdirTemp workDir: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(workDir) })

	mgr, err := sandbox.NewManager(sandbox.Options{
		Volumes:     volumes,
		Egress:      egMgr,
		VMM:         failDriver,
		BlockServer: blkDriver,
		Images:      resolver,
		WorkDir:     workDir,
		LeaseTTL:    3 * time.Second,
	})
	if err != nil {
		t.Fatalf("sandbox.NewManager: %v", err)
	}
	t.Cleanup(func() { _ = mgr.Close() })

	env := &sandboxTestEnv{
		pool:         pool,
		objects:      objects,
		layers:       layers,
		outbox:       outbox,
		cache:        cache,
		volumes:      volumes,
		blockDataDir: blockDataDir,
		egressMgr:    egMgr,
		mockVMM:      mockVMM,
		vmmDriver:    failDriver,
		blkDriver:    blkDriver,
		mgr:          mgr,
		baseLayer:    lm.ID,
		baseUsage:    volume.Usage{Bytes: int64(len(osRelData)), Files: 2},
	}

	if startRunner {
		env.startRunner(t)
	}

	return env
}

func (e *sandboxTestEnv) startRunner(t *testing.T) {
	t.Helper()
	e.outbox.start()
}

func (e *sandboxTestEnv) stopRunner() {
	e.outbox.stop()
}

func mutateSandboxFS(t *testing.T, dev *volume.BlockMount, cmds []string) {
	t.Helper()
	if _, err := exec.LookPath("debugfs"); err != nil {
		t.Skip("debugfs not installed")
	}

	tmpDir := t.TempDir()
	imgPath := filepath.Join(tmpDir, "disk.img")
	f, err := os.Create(imgPath)
	if err != nil {
		t.Fatalf("Create temp img: %v", err)
	}
	if err := f.Truncate(dev.Size()); err != nil {
		_ = f.Close()
		t.Fatalf("Truncate temp img: %v", err)
	}

	const bs = 4096
	totalBlocks := dev.Size() / bs
	origBlocks := make(map[int64][]byte)
	buf := make([]byte, bs)
	zeroBlk := make([]byte, bs)
	for blk := range totalBlocks {
		off := blk * bs
		if _, err := dev.ReadAt(buf, off); err != nil {
			_ = f.Close()
			t.Fatalf("dev.ReadAt blk %d: %v", blk, err)
		}
		if !bytes.Equal(buf, zeroBlk) {
			cp := slices.Clone(buf)
			origBlocks[blk] = cp
			if _, err := f.WriteAt(cp, off); err != nil {
				_ = f.Close()
				t.Fatalf("WriteAt temp img: %v", err)
			}
		}
	}
	if err := f.Close(); err != nil {
		t.Fatalf("Close temp img: %v", err)
	}

	cmdFile := filepath.Join(tmpDir, "cmds.txt")
	if err := os.WriteFile(cmdFile, []byte(strings.Join(cmds, "\n")+"\n"), 0o644); err != nil {
		t.Fatalf("WriteFile cmds: %v", err)
	}
	out, err := exec.Command("debugfs", "-w", "-f", cmdFile, imgPath).CombinedOutput()
	if err != nil {
		t.Fatalf("debugfs failed: %v\noutput:\n%s", err, string(out))
	}

	rf, err := os.Open(imgPath)
	if err != nil {
		t.Fatalf("Open modified img: %v", err)
	}
	defer rf.Close()

	for blk := range totalBlocks {
		off := blk * bs
		if _, err := rf.ReadAt(buf, off); err != nil {
			t.Fatalf("rf.ReadAt blk %d: %v", blk, err)
		}
		orig, hadOrig := origBlocks[blk]
		if !hadOrig {
			if bytes.Equal(buf, zeroBlk) {
				continue
			}
		} else if bytes.Equal(buf, orig) {
			continue
		}
		if _, err := dev.WriteAt(buf, off); err != nil {
			t.Fatalf("dev.WriteAt dirty blk %d: %v", blk, err)
		}
	}
}

func TestValidationAndRollbackBehavior(t *testing.T) {
	env := setupSandboxEnv(t, true, nil)
	ctx := context.Background()

	if _, err := env.mgr.Create(ctx, sandbox.CreateOptions{}); !errors.Is(err, sandbox.ErrInvalidInput) {
		t.Fatalf("expected ErrInvalidInput when neither Existing nor NewVolume is set, got %v", err)
	}
	if _, err := env.mgr.Create(ctx, sandbox.CreateOptions{
		Existing:  &sandbox.ExistingVolumeSpec{VolumeID: "v1", Branch: "main"},
		NewVolume: &sandbox.NewRootfsVolumeSpec{ImageRef: "alpine:latest"},
	}); !errors.Is(err, sandbox.ErrInvalidInput) {
		t.Fatalf("expected ErrInvalidInput when both Existing and NewVolume are set, got %v", err)
	}
	if _, err := env.mgr.Create(ctx, sandbox.CreateOptions{
		NewVolume: &sandbox.NewRootfsVolumeSpec{ImageRef: ""},
	}); !errors.Is(err, sandbox.ErrInvalidInput) {
		t.Fatalf("expected ErrInvalidInput for empty ImageRef, got %v", err)
	}

	dataVol, dataInit, err := env.volumes.CreateVolume(ctx, volume.CreateVolumeOptions{
		Name: "data-only",
		Kind: volume.VolumeKindData,
	})
	if err != nil {
		t.Fatalf("CreateVolume data: %v", err)
	}
	if _, err := env.volumes.WaitCommitReady(ctx, dataVol.ID, dataInit.ID); err != nil {
		t.Fatalf("WaitCommitReady data: %v", err)
	}

	if _, err := env.mgr.Create(ctx, sandbox.CreateOptions{
		Existing: &sandbox.ExistingVolumeSpec{VolumeID: dataVol.ID, Branch: ""},
	}); !errors.Is(err, sandbox.ErrInvalidInput) {
		t.Fatalf("expected ErrInvalidInput for missing Branch, got %v", err)
	}
	if _, err := env.mgr.Create(ctx, sandbox.CreateOptions{
		Existing: &sandbox.ExistingVolumeSpec{VolumeID: "", Branch: "main"},
	}); !errors.Is(err, sandbox.ErrInvalidInput) {
		t.Fatalf("expected ErrInvalidInput for missing VolumeID, got %v", err)
	}
	if _, err := env.mgr.Create(ctx, sandbox.CreateOptions{
		Existing: &sandbox.ExistingVolumeSpec{VolumeID: dataVol.ID, Branch: dataVol.DefaultBranch},
	}); !errors.Is(err, sandbox.ErrVolumeKindMismatch) {
		t.Fatalf("expected ErrVolumeKindMismatch for data volume, got %v", err)
	}

	volsBefore, err := env.volumes.ListVolumes(ctx)
	if err != nil {
		t.Fatalf("ListVolumes: %v", err)
	}
	env.vmmDriver.failNext.Store(true)
	if _, err := env.mgr.Create(ctx, sandbox.CreateOptions{
		NewVolume: &sandbox.NewRootfsVolumeSpec{
			ImageRef:   "alpine:3.20",
			VolumeName: "should-rollback-vmm-fail",
		},
	}); err == nil {
		t.Fatalf("expected Create(NewVolume) to fail on VMM Start error")
	}
	volsAfterVMMFail, err := env.volumes.ListVolumes(ctx)
	if err != nil {
		t.Fatalf("ListVolumes after VMM fail: %v", err)
	}
	if len(volsAfterVMMFail) != len(volsBefore) {
		t.Fatalf("expected new volume rollback on VMM failure: before=%d after=%d", len(volsBefore), len(volsAfterVMMFail))
	}

	env.cache.SetFailAll(errors.New("cache disk offline"))
	if _, err := env.mgr.Create(ctx, sandbox.CreateOptions{
		NewVolume: &sandbox.NewRootfsVolumeSpec{
			ImageRef:   "alpine:3.20",
			VolumeName: "should-rollback-outbox-fail",
		},
	}); !errors.Is(err, volume.ErrCommitFailed) {
		t.Fatalf("expected Create(NewVolume) to fail fast with ErrCommitFailed, got %v", err)
	}
	env.cache.SetFailAll(nil)

	volsAfterOutboxFail, err := env.volumes.ListVolumes(ctx)
	if err != nil {
		t.Fatalf("ListVolumes after outbox fail: %v", err)
	}
	if len(volsAfterOutboxFail) != len(volsBefore) {
		t.Fatalf("expected new volume rollback on outbox failure: before=%d after=%d", len(volsBefore), len(volsAfterOutboxFail))
	}

	existingVol, existingInit, err := env.volumes.CreateVolume(ctx, volume.CreateVolumeOptions{
		Name: "preserve-me",
		Kind: volume.VolumeKindRootfs,
		Rootfs: &volume.RootfsSource{
			ImageRef:    "alpine:3.20",
			BaseLayerID: env.baseLayer,
			BaseUsage:   env.baseUsage,
		},
	})
	if err != nil {
		t.Fatalf("CreateVolume existing rootfs: %v", err)
	}
	if _, err := env.volumes.WaitCommitReady(ctx, existingVol.ID, existingInit.ID); err != nil {
		t.Fatalf("WaitCommitReady existing rootfs: %v", err)
	}

	env.vmmDriver.failNext.Store(true)
	if _, err := env.mgr.Create(ctx, sandbox.CreateOptions{
		Existing: &sandbox.ExistingVolumeSpec{
			VolumeID: existingVol.ID,
			Branch:   existingVol.DefaultBranch,
		},
	}); err == nil {
		t.Fatalf("expected Create(Existing) to fail on VMM Start error")
	}
	if _, err := env.volumes.GetVolume(ctx, existingVol.ID); err != nil {
		t.Fatalf("existing volume must NEVER be deleted on sandbox failure: %v", err)
	}
	mounts, err := env.volumes.ListMounts(ctx, existingVol.ID)
	if err != nil {
		t.Fatalf("ListMounts: %v", err)
	}
	if len(mounts) != 0 {
		t.Fatalf("expected lease released after failed Create(Existing), got %d mounts", len(mounts))
	}
}

func TestHotCommitUnblockedConsecutiveAndMountGating(t *testing.T) {
	env := setupSandboxEnv(t, true, nil)
	ctx := context.Background()

	sb, err := env.mgr.Create(ctx, sandbox.CreateOptions{
		NewVolume: &sandbox.NewRootfsVolumeSpec{
			ImageRef:   "bowl/base:v8",
			VolumeName: "hot-commit-vol",
		},
	})
	if err != nil {
		t.Fatalf("Create(NewVolume): %v", err)
	}

	execResp, err := env.mgr.Exec(ctx, sb.ID, sandbox.ExecRequest{
		Command: "uname",
		Args:    []string{"-a"},
	})
	if err != nil || execResp.ExitCode != 0 || string(execResp.Stdout) != "uname:-a" {
		t.Fatalf("Exec unexpected result: resp=%+v err=%v", execResp, err)
	}

	env.stopRunner()

	dev, err := env.mgr.BlockDevice(sb.ID)
	if err != nil {
		t.Fatalf("BlockDevice: %v", err)
	}

	payloadDir := t.TempDir()
	f1 := filepath.Join(payloadDir, "step1.txt")
	if err := os.WriteFile(f1, []byte("from-hot-commit-c2\n"), 0o644); err != nil {
		t.Fatalf("WriteFile f1: %v", err)
	}
	mutateSandboxFS(t, dev, []string{
		"mkdir /workspace",
		fmt.Sprintf("write %s /workspace/step1.txt", f1),
	})

	c2, err := env.mgr.Commit(ctx, sb.ID, sandbox.CommitOptions{
		Message: "hot commit C2",
		Author:  "tester",
	})
	if err != nil {
		t.Fatalf("Hot Commit C2: %v", err)
	}
	if c2.Status != volume.CommitStatusProcessing {
		t.Fatalf("expected C2 to return immediately in processing status, got %s", c2.Status)
	}

	execResp2, err := env.mgr.Exec(ctx, sb.ID, sandbox.ExecRequest{Command: "echo", Args: []string{"still-alive"}})
	if err != nil || execResp2.ExitCode != 0 {
		t.Fatalf("running sandbox must remain unblocked during processing: resp=%+v err=%v", execResp2, err)
	}

	f2 := filepath.Join(payloadDir, "step2.txt")
	if err := os.WriteFile(f2, []byte("from-hot-commit-c3\n"), 0o644); err != nil {
		t.Fatalf("WriteFile f2: %v", err)
	}
	mutateSandboxFS(t, dev, []string{
		fmt.Sprintf("write %s /workspace/step2.txt", f2),
	})

	c3, err := env.mgr.Commit(ctx, sb.ID, sandbox.CommitOptions{
		Message: "hot commit C3",
		Author:  "tester",
	})
	if err != nil {
		t.Fatalf("Consecutive Hot Commit C3: %v", err)
	}
	if c3.Status != volume.CommitStatusProcessing {
		t.Fatalf("expected C3 to return immediately in processing status, got %s", c3.Status)
	}
	if len(c3.ParentIDs) != 1 || c3.ParentIDs[0] != c2.ID {
		t.Fatalf("expected C3 parent=%s, got %v", c2.ID, c3.ParentIDs)
	}

	if _, err := env.volumes.AcquireMount(ctx, volume.AcquireMountOptions{
		VolumeID:   sb.VolumeID,
		Branch:     sb.Branch,
		Mode:       volume.MountModeRO,
		HolderKind: volume.MountHolderFUSE,
		HolderID:   "fuse-reader-1",
	}); !errors.Is(err, volume.ErrCommitNotReady) {
		t.Fatalf("expected FUSE AcquireMount(ro) to be rejected with ErrCommitNotReady, got %v", err)
	}

	if _, err := env.mgr.Create(ctx, sandbox.CreateOptions{
		Existing: &sandbox.ExistingVolumeSpec{
			VolumeID: sb.VolumeID,
			Branch:   sb.Branch,
			ReadOnly: true,
		},
	}); !errors.Is(err, volume.ErrCommitNotReady) {
		t.Fatalf("expected new sandbox Create(Existing) to be rejected with ErrCommitNotReady, got %v", err)
	}

	env.startRunner(t)

	c2Ready, err := env.volumes.WaitCommitReady(ctx, sb.VolumeID, c2.ID)
	if err != nil {
		t.Fatalf("WaitCommitReady C2: %v", err)
	}
	c3Ready, err := env.volumes.WaitCommitReady(ctx, sb.VolumeID, c3.ID)
	if err != nil {
		t.Fatalf("WaitCommitReady C3: %v", err)
	}
	if c2Ready.Status != volume.CommitStatusSuccess || c3Ready.Status != volume.CommitStatusSuccess {
		t.Fatalf("expected C2 and C3 success, got %s and %s", c2Ready.Status, c3Ready.Status)
	}

	fuseMount, err := env.volumes.AcquireMount(ctx, volume.AcquireMountOptions{
		VolumeID:   sb.VolumeID,
		Branch:     sb.Branch,
		Mode:       volume.MountModeRO,
		HolderKind: volume.MountHolderFUSE,
		HolderID:   "fuse-reader-1",
	})
	if err != nil {
		t.Fatalf("FUSE AcquireMount(ro) after ready: %v", err)
	}
	if fuseMount.CommitID != c3Ready.ID || fuseMount.LayerID != c3Ready.LayerID {
		t.Fatalf("FUSE mount returned stale commit/layer: got (%s, %s), want (%s, %s)",
			fuseMount.CommitID, fuseMount.LayerID, c3Ready.ID, c3Ready.LayerID)
	}
	rawTree, err := env.volumes.LoadRawTree(ctx, fuseMount.LayerID)
	if err != nil {
		t.Fatalf("LoadRawTree for FUSE: %v", err)
	}
	if len(rawTree) < 5 {
		t.Fatalf("expected full raw tree with new files, got %d inodes", len(rawTree))
	}
	if err := env.volumes.ReleaseMount(ctx, fuseMount.ID); err != nil {
		t.Fatalf("ReleaseMount FUSE: %v", err)
	}

	if err := env.mgr.Destroy(ctx, sb.ID); err != nil {
		t.Fatalf("Destroy original sandbox: %v", err)
	}

	sb2, err := env.mgr.Create(ctx, sandbox.CreateOptions{
		Existing: &sandbox.ExistingVolumeSpec{
			VolumeID: sb.VolumeID,
			Branch:   sb.Branch,
		},
	})
	if err != nil {
		t.Fatalf("Create(Existing) after ready: %v", err)
	}
	if sb2.BaseCommitID != c3Ready.ID {
		t.Fatalf("expected sb2 BaseCommitID=%s, got %s", c3Ready.ID, sb2.BaseCommitID)
	}

	dev2, err := env.mgr.BlockDevice(sb2.ID)
	if err != nil {
		t.Fatalf("BlockDevice sb2: %v", err)
	}
	parsed, err := ext4blk.ReadFS(dev2)
	if err != nil {
		t.Fatalf("ReadFS sb2: %v", err)
	}
	got1, err := parsed.ReadFile(parsed.ByPath["/workspace/step1.txt"])
	if err != nil || string(got1) != "from-hot-commit-c2\n" {
		t.Fatalf("sb2 /workspace/step1.txt mismatch: got=%q err=%v", string(got1), err)
	}
	got2, err := parsed.ReadFile(parsed.ByPath["/workspace/step2.txt"])
	if err != nil || string(got2) != "from-hot-commit-c3\n" {
		t.Fatalf("sb2 /workspace/step2.txt mismatch: got=%q err=%v", string(got2), err)
	}

	if err := env.mgr.Destroy(ctx, sb2.ID); err != nil {
		t.Fatalf("Destroy sb2: %v", err)
	}
}

func TestOutboxFailureAndRetryCommitCacheRecovery(t *testing.T) {
	env := setupSandboxEnv(t, true, nil)
	ctx := context.Background()

	sb, err := env.mgr.Create(ctx, sandbox.CreateOptions{
		NewVolume: &sandbox.NewRootfsVolumeSpec{
			ImageRef:   "bowl/base:v8",
			VolumeName: "retry-recovery-vol",
		},
	})
	if err != nil {
		t.Fatalf("Create(NewVolume): %v", err)
	}

	dev, err := env.mgr.BlockDevice(sb.ID)
	if err != nil {
		t.Fatalf("BlockDevice: %v", err)
	}
	fPath := filepath.Join(t.TempDir(), "retry.txt")
	if err := os.WriteFile(fPath, []byte("recovered-after-retry"), 0o644); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	mutateSandboxFS(t, dev, []string{
		fmt.Sprintf("write %s /retry.txt", fPath),
	})

	env.cache.SetFailAll(errors.New("simulated cache backend outage"))
	c2, err := env.mgr.Commit(ctx, sb.ID, sandbox.CommitOptions{Message: "will fail cache"})
	if err != nil {
		t.Fatalf("Hot Commit: %v", err)
	}

	if _, err := env.volumes.WaitCommitReady(ctx, sb.VolumeID, c2.ID); !errors.Is(err, volume.ErrCommitFailed) {
		t.Fatalf("expected ErrCommitFailed from WaitCommitReady, got %v", err)
	}

	if _, err := env.volumes.AcquireMount(ctx, volume.AcquireMountOptions{
		VolumeID:   sb.VolumeID,
		Branch:     sb.Branch,
		Mode:       volume.MountModeRO,
		HolderKind: volume.MountHolderFUSE,
		HolderID:   "fuse-blocked",
	}); !errors.Is(err, volume.ErrCommitFailed) {
		t.Fatalf("expected AcquireMount to reject failed commit with ErrCommitFailed, got %v", err)
	}

	if _, err := env.mgr.Create(ctx, sandbox.CreateOptions{
		Existing: &sandbox.ExistingVolumeSpec{
			VolumeID: sb.VolumeID,
			Branch:   sb.Branch,
			ReadOnly: true,
		},
	}); !errors.Is(err, volume.ErrCommitFailed) {
		t.Fatalf("expected sandbox Create(Existing) to reject failed commit with ErrCommitFailed, got %v", err)
	}

	env.cache.SetFailAll(nil)
	retried, err := env.retryCommitCache(ctx, sb.VolumeID, c2.ID)
	if err != nil {
		t.Fatalf("RetryCommitCache: %v", err)
	}
	if retried.Status != volume.CommitStatusProcessing {
		t.Fatalf("expected processing after RetryCommitCache, got %s", retried.Status)
	}

	c2Ready, err := env.volumes.WaitCommitReady(ctx, sb.VolumeID, c2.ID)
	if err != nil {
		t.Fatalf("WaitCommitReady after retry: %v", err)
	}
	if c2Ready.Status != volume.CommitStatusSuccess {
		t.Fatalf("expected success after retry, got %s", c2Ready.Status)
	}

	if err := env.mgr.Destroy(ctx, sb.ID); err != nil {
		t.Fatalf("Destroy sb: %v", err)
	}

	sbRecovered, err := env.mgr.Create(ctx, sandbox.CreateOptions{
		Existing: &sandbox.ExistingVolumeSpec{
			VolumeID: sb.VolumeID,
			Branch:   sb.Branch,
		},
	})
	if err != nil {
		t.Fatalf("Create(Existing) after retry recovery: %v", err)
	}
	defer env.mgr.Destroy(ctx, sbRecovered.ID)

	got, err := env.volumes.ReadFile(ctx, sb.VolumeID, string(c2Ready.ID), "/retry.txt")
	if err != nil || string(got) != "recovered-after-retry" {
		t.Fatalf("unexpected /retry.txt: got=%q err=%v", string(got), err)
	}
}

func TestForkDiffMergeAndFailFast(t *testing.T) {
	env := setupSandboxEnv(t, true, nil)
	ctx := context.Background()

	parent, err := env.mgr.Create(ctx, sandbox.CreateOptions{
		NewVolume: &sandbox.NewRootfsVolumeSpec{
			ImageRef:   "bowl/base:v8",
			VolumeName: "fork-merge-vol",
		},
	})
	if err != nil {
		t.Fatalf("Create parent: %v", err)
	}

	parentDev, err := env.mgr.BlockDevice(parent.ID)
	if err != nil {
		t.Fatalf("BlockDevice parent: %v", err)
	}
	pFile := filepath.Join(t.TempDir(), "parent.txt")
	if err := os.WriteFile(pFile, []byte("parent-state\n"), 0o644); err != nil {
		t.Fatalf("WriteFile parent: %v", err)
	}
	mutateSandboxFS(t, parentDev, []string{
		fmt.Sprintf("write %s /parent.txt", pFile),
	})

	env.cache.SetFailAll(errors.New("outbox boom during fork"))
	if _, err := env.mgr.Fork(ctx, parent.ID, sandbox.ForkOptions{
		NewBranch:        "failed-fork",
		CommitBeforeFork: true,
		CommitOptions:    sandbox.CommitOptions{Message: "commit before failed fork"},
	}); !errors.Is(err, volume.ErrCommitFailed) {
		t.Fatalf("expected Fork(CommitBeforeFork=true) to fail fast with ErrCommitFailed, got %v", err)
	}
	if _, err := env.volumes.GetBranch(ctx, parent.VolumeID, "failed-fork"); !errors.Is(err, volume.ErrNotFound) {
		t.Fatalf("expected no branch created when CommitBeforeFork outbox fails, got err=%v", err)
	}

	env.cache.SetFailAll(nil)
	parentInfo, err := env.mgr.Get(ctx, parent.ID)
	if err != nil {
		t.Fatalf("Get parent: %v", err)
	}
	if _, err := env.retryCommitCache(ctx, parent.VolumeID, parentInfo.BaseCommitID); err != nil {
		t.Fatalf("RetryCommitCache parent: %v", err)
	}
	if _, err := env.volumes.WaitCommitReady(ctx, parent.VolumeID, parentInfo.BaseCommitID); err != nil {
		t.Fatalf("WaitCommitReady parent: %v", err)
	}

	childNoCommit, err := env.mgr.Fork(ctx, parent.ID, sandbox.ForkOptions{
		NewBranch:        "feat-no-commit",
		CommitBeforeFork: false,
	})
	if err != nil {
		t.Fatalf("Fork(CommitBeforeFork=false): %v", err)
	}
	childNoCommitDev, err := env.mgr.BlockDevice(childNoCommit.ID)
	if err != nil {
		t.Fatalf("BlockDevice childNoCommit: %v", err)
	}
	cFile := filepath.Join(t.TempDir(), "child.txt")
	if err := os.WriteFile(cFile, []byte("child-feature-work\n"), 0o644); err != nil {
		t.Fatalf("WriteFile child: %v", err)
	}
	mutateSandboxFS(t, childNoCommitDev, []string{
		fmt.Sprintf("write %s /child.txt", cFile),
	})
	childCommit, err := env.mgr.Commit(ctx, childNoCommit.ID, sandbox.CommitOptions{Message: "child feature"})
	if err != nil {
		t.Fatalf("Commit child: %v", err)
	}
	if _, err := env.volumes.WaitCommitReady(ctx, parent.VolumeID, childCommit.ID); err != nil {
		t.Fatalf("WaitCommitReady child: %v", err)
	}

	p2File := filepath.Join(t.TempDir(), "parent2.txt")
	if err := os.WriteFile(p2File, []byte("parent-v2\n"), 0o644); err != nil {
		t.Fatalf("WriteFile parent2: %v", err)
	}
	mutateSandboxFS(t, parentDev, []string{
		fmt.Sprintf("write %s /parent2.txt", p2File),
	})

	childWithCommit, err := env.mgr.Fork(ctx, parent.ID, sandbox.ForkOptions{
		NewBranch:        "feat-with-commit",
		CommitBeforeFork: true,
		CommitOptions:    sandbox.CommitOptions{Message: "commit before fork"},
	})
	if err != nil {
		t.Fatalf("Fork(CommitBeforeFork=true): %v", err)
	}
	gotP2, err := env.volumes.ReadFile(ctx, parent.VolumeID, "feat-with-commit", "/parent2.txt")
	if err != nil || string(gotP2) != "parent-v2\n" {
		t.Fatalf("feat-with-commit missing /parent2.txt: got=%q err=%v", string(gotP2), err)
	}

	env.vmmDriver.failNext.Store(true)
	if _, err := env.mgr.Fork(ctx, parent.ID, sandbox.ForkOptions{
		NewBranch:        "rollback-branch",
		CommitBeforeFork: false,
	}); err == nil {
		t.Fatalf("expected Fork to fail when child VMM start fails")
	}
	if _, err := env.volumes.GetBranch(ctx, parent.VolumeID, "rollback-branch"); !errors.Is(err, volume.ErrNotFound) {
		t.Fatalf("expected newly created branch to be rolled back on child Create failure, got err=%v", err)
	}

	diffs, err := env.volumes.Diff(ctx, parent.VolumeID, "main", "feat-no-commit", "/")
	if err != nil {
		t.Fatalf("volume.Diff: %v", err)
	}
	foundChildDiff := false
	for _, d := range diffs {
		if d.Path == "/child.txt" && d.Kind == layer.DiffAdded {
			foundChildDiff = true
		}
	}
	if !foundChildDiff {
		t.Fatalf("expected /child.txt added in Diff, got %+v", diffs)
	}

	mergeRes, err := env.volumes.Merge(ctx, parent.VolumeID, "main", "feat-no-commit", volume.MergeOptions{
		Message: "merge feat-no-commit into main",
	})
	if err != nil {
		t.Fatalf("volume.Merge: %v", err)
	}
	if _, err := env.volumes.WaitCommitReady(ctx, parent.VolumeID, mergeRes.Commit.ID); err != nil {
		t.Fatalf("WaitCommitReady merge: %v", err)
	}
	mergedChild, err := env.volumes.ReadFile(ctx, parent.VolumeID, "main", "/child.txt")
	if err != nil || string(mergedChild) != "child-feature-work\n" {
		t.Fatalf("merged /child.txt mismatch: got=%q err=%v", string(mergedChild), err)
	}
	mergedParent2, err := env.volumes.ReadFile(ctx, parent.VolumeID, "main", "/parent2.txt")
	if err != nil || string(mergedParent2) != "parent-v2\n" {
		t.Fatalf("merged /parent2.txt mismatch: got=%q err=%v", string(mergedParent2), err)
	}

	_ = env.mgr.Destroy(ctx, childWithCommit.ID)
	_ = env.mgr.Destroy(ctx, childNoCommit.ID)
	_ = env.mgr.Destroy(ctx, parent.ID)
}

func TestEgressPolicyMITMSecretInjectionAndRedactedAudit(t *testing.T) {
	ctx := context.Background()
	const placeholder = "BOWL_SECRET_API_TOKEN_PLACEHOLDER"
	const realSecret = "sk-live-super-secret-value-99999"

	var gotUpstreamAuth atomic.Value
	upstream := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotUpstreamAuth.Store(r.Header.Get("Authorization"))
		_, _ = w.Write([]byte("upstream-mitm-ok"))
	}))
	defer upstream.Close()

	uParsed, err := url.Parse(upstream.URL)
	if err != nil {
		t.Fatalf("url.Parse upstream: %v", err)
	}
	upstreamPort, err := strconv.Atoi(uParsed.Port())
	if err != nil {
		t.Fatalf("parse port: %v", err)
	}

	upstreamRoots := x509.NewCertPool()
	upstreamRoots.AddCert(upstream.Certificate())

	masterKey := bytes.Repeat([]byte{0x42}, 32)
	resolver := &staticResolver{
		records: map[string][]netip.Addr{
			"api.allowed.test": {netip.MustParseAddr("127.0.0.1")},
			"api.blocked.test": {netip.MustParseAddr("127.0.0.1")},
		},
	}

	env := setupSandboxEnv(t, true, &egress.ManagerOptions{
		MasterKey: masterKey,
		Isolator:  egress.NewLoopbackIsolator(),
		Resolver:  resolver,
		UpstreamTLSConfig: &tls.Config{
			RootCAs:    upstreamRoots,
			ServerName: "127.0.0.1",
			MinVersion: tls.VersionTLS12,
		},
	})

	pol, err := env.egressMgr.CreatePolicy(ctx, egress.CreatePolicyOptions{
		Name:            "sandbox-egress-pol",
		DefaultAction:   egress.ActionDeny,
		AllowDomains:    []string{"api.allowed.test"},
		DenyDomains:     []string{"api.blocked.test"},
		AllowedPorts:    []int{upstreamPort},
		AllowPrivateIPs: true,
	})
	if err != nil {
		t.Fatalf("CreatePolicy: %v", err)
	}
	sec, err := env.egressMgr.CreateSecret(ctx, egress.CreateSecretOptions{
		Name:         "api-token",
		Placeholder:  placeholder,
		Value:        realSecret,
		AllowedHosts: []string{"api.allowed.test"},
		HeaderNames:  []string{"Authorization"},
	})
	if err != nil {
		t.Fatalf("CreateSecret: %v", err)
	}
	if err := env.egressMgr.BindSecret(ctx, pol.ID, sec.ID); err != nil {
		t.Fatalf("BindSecret: %v", err)
	}

	sb, err := env.mgr.Create(ctx, sandbox.CreateOptions{
		NewVolume: &sandbox.NewRootfsVolumeSpec{
			ImageRef:   "bowl/base:v8",
			VolumeName: "egress-test-vol",
		},
		EgressPolicyID: pol.ID,
	})
	if err != nil {
		t.Fatalf("Create sandbox with egress policy: %v", err)
	}
	defer env.mgr.Destroy(ctx, sb.ID)

	if sb.Egress == nil || sb.Egress.ProxyURL == "" || len(sb.Egress.CACertPEM) == 0 {
		t.Fatalf("expected egress attachment with ProxyURL and CACertPEM, got %+v", sb.Egress)
	}

	proxyURL, err := url.Parse(sb.Egress.ProxyURL)
	if err != nil {
		t.Fatalf("parse ProxyURL: %v", err)
	}
	caPool := x509.NewCertPool()
	if !caPool.AppendCertsFromPEM(sb.Egress.CACertPEM) {
		t.Fatalf("failed to parse sandbox ephemeral CA PEM")
	}

	client := &http.Client{
		Transport: &http.Transport{
			Proxy:             http.ProxyURL(proxyURL),
			DisableKeepAlives: true,
			TLSClientConfig: &tls.Config{
				RootCAs:    caPool,
				MinVersion: tls.VersionTLS12,
			},
		},
	}

	reqAllowed, _ := http.NewRequest(http.MethodGet, fmt.Sprintf("https://api.allowed.test:%d/v1/secret?token=dropme", upstreamPort), nil)
	reqAllowed.Header.Set("Authorization", "Bearer "+placeholder)
	resp, err := client.Do(reqAllowed)
	if err != nil {
		t.Fatalf("MITM allowed HTTPS request failed: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK || string(body) != "upstream-mitm-ok" {
		t.Fatalf("unexpected MITM response: status=%d body=%q", resp.StatusCode, string(body))
	}
	if got := gotUpstreamAuth.Load().(string); got != "Bearer "+realSecret {
		t.Fatalf("expected real secret injected upstream, got %q", got)
	}

	reqDenied, _ := http.NewRequest(http.MethodGet, fmt.Sprintf("https://api.blocked.test:%d/v1/nope", upstreamPort), nil)
	if respDenied, err := client.Do(reqDenied); err == nil {
		_ = respDenied.Body.Close()
		t.Fatalf("expected denied domain request to fail CONNECT, got status %d", respDenied.StatusCode)
	}

	var events []egress.AuditEvent
	deadline := time.Now().Add(2 * time.Second)
	for {
		events, err = env.egressMgr.ListAuditEvents(ctx, egress.AuditFilter{
			SandboxID: string(sb.ID),
			Limit:     20,
		})
		if err != nil {
			t.Fatalf("ListAuditEvents: %v", err)
		}
		if len(events) >= 2 || time.Now().After(deadline) {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if len(events) < 2 {
		t.Fatalf("expected at least 2 persisted audit events, got %d", len(events))
	}
	sawAllowed := false
	sawDenied := false
	for _, ev := range events {
		if strings.Contains(ev.Path, "dropme") || strings.Contains(ev.Reason, realSecret) || strings.Contains(ev.Path, realSecret) {
			t.Fatalf("audit event leaked query or secret: %+v", ev)
		}
		if ev.Host == "api.allowed.test" && ev.Decision == egress.ActionAllow && ev.SecretInjected {
			sawAllowed = true
		}
		if ev.Host == "api.blocked.test" && ev.Decision == egress.ActionDeny {
			sawDenied = true
		}
	}
	if !sawAllowed || !sawDenied {
		t.Fatalf("expected both allowed (MITM injected) and denied audit events, got %+v", events)
	}
}

func TestLeaseExclusivityAndMountProtection(t *testing.T) {
	env := setupSandboxEnv(t, true, nil)
	ctx := context.Background()

	sb1, err := env.mgr.Create(ctx, sandbox.CreateOptions{
		NewVolume: &sandbox.NewRootfsVolumeSpec{
			ImageRef:   "bowl/base:v8",
			VolumeName: "lease-exclusivity-vol",
		},
	})
	if err != nil {
		t.Fatalf("Create sb1: %v", err)
	}

	if _, err := env.mgr.Create(ctx, sandbox.CreateOptions{
		Existing: &sandbox.ExistingVolumeSpec{
			VolumeID: sb1.VolumeID,
			Branch:   sb1.Branch,
		},
	}); !errors.Is(err, volume.ErrMountActive) {
		t.Fatalf("expected rw sandbox conflict to return ErrMountActive, got %v", err)
	}

	if _, err := env.volumes.AcquireMount(ctx, volume.AcquireMountOptions{
		VolumeID:   sb1.VolumeID,
		Branch:     sb1.Branch,
		Mode:       volume.MountModeRW,
		HolderKind: volume.MountHolderFUSE,
		HolderID:   "fuse-rw-conflict",
	}); !errors.Is(err, volume.ErrMountActive) {
		t.Fatalf("expected rw FUSE conflict to return ErrMountActive, got %v", err)
	}

	if err := env.volumes.DeleteVolume(ctx, sb1.VolumeID); !errors.Is(err, volume.ErrMountActive) {
		t.Fatalf("expected DeleteVolume blocked with ErrMountActive, got %v", err)
	}
	if _, err := env.volumes.ResetBranch(ctx, sb1.VolumeID, sb1.Branch, string(sb1.BaseCommitID), volume.ResetBranchOptions{}); !errors.Is(err, volume.ErrMountActive) {
		t.Fatalf("expected ResetBranch blocked with ErrMountActive, got %v", err)
	}

	sbRO, err := env.mgr.Create(ctx, sandbox.CreateOptions{
		Existing: &sandbox.ExistingVolumeSpec{
			VolumeID: sb1.VolumeID,
			Branch:   sb1.Branch,
			ReadOnly: true,
		},
	})
	if err != nil {
		t.Fatalf("expected ro sandbox alongside rw sandbox to succeed, got %v", err)
	}
	if _, err := env.mgr.Commit(ctx, sbRO.ID, sandbox.CommitOptions{Message: "ro commit"}); !errors.Is(err, sandbox.ErrReadOnly) {
		t.Fatalf("expected Commit on ro sandbox to return ErrReadOnly, got %v", err)
	}

	list, err := env.mgr.List(ctx)
	if err != nil || len(list) != 2 {
		t.Fatalf("expected 2 running sandboxes, got %d (err=%v)", len(list), err)
	}

	if err := env.mgr.Destroy(ctx, sbRO.ID); err != nil {
		t.Fatalf("Destroy sbRO: %v", err)
	}
	if err := env.mgr.Destroy(ctx, sb1.ID); err != nil {
		t.Fatalf("Destroy sb1: %v", err)
	}

	if _, err := env.volumes.GetVolume(ctx, sb1.VolumeID); err != nil {
		t.Fatalf("Destroy must NEVER delete volume: %v", err)
	}

	if _, err := env.volumes.CreateBranch(ctx, sb1.VolumeID, "temp-branch", sb1.Branch); err != nil {
		t.Fatalf("CreateBranch temp-branch: %v", err)
	}
	sbBranch, err := env.mgr.Create(ctx, sandbox.CreateOptions{
		Existing: &sandbox.ExistingVolumeSpec{
			VolumeID: sb1.VolumeID,
			Branch:   "temp-branch",
		},
	})
	if err != nil {
		t.Fatalf("Create sbBranch: %v", err)
	}
	if err := env.volumes.DeleteBranch(ctx, sb1.VolumeID, "temp-branch"); !errors.Is(err, volume.ErrMountActive) {
		t.Fatalf("expected DeleteBranch blocked with ErrMountActive, got %v", err)
	}
	if err := env.mgr.Destroy(ctx, sbBranch.ID); err != nil {
		t.Fatalf("Destroy sbBranch: %v", err)
	}
	if err := env.volumes.DeleteBranch(ctx, sb1.VolumeID, "temp-branch"); err != nil {
		t.Fatalf("expected DeleteBranch allowed after Destroy, got %v", err)
	}

	if _, err := env.volumes.ResetBranch(ctx, sb1.VolumeID, sb1.Branch, string(sb1.BaseCommitID), volume.ResetBranchOptions{}); err != nil {
		t.Fatalf("expected ResetBranch allowed after Destroy, got %v", err)
	}
	if err := env.volumes.DeleteVolume(ctx, sb1.VolumeID); err != nil {
		t.Fatalf("expected DeleteVolume allowed after Destroy, got %v", err)
	}
}

func TestHostDeltaPersistenceAcrossRestartAndCleanDestroy(t *testing.T) {
	env := setupSandboxEnv(t, true, nil)
	ctx := context.Background()

	sb1, err := env.mgr.Create(ctx, sandbox.CreateOptions{
		NewVolume: &sandbox.NewRootfsVolumeSpec{
			ImageRef:   "bowl/base:v8",
			VolumeName: "delta-persist-vol",
		},
	})
	if err != nil {
		t.Fatalf("Create sb1: %v", err)
	}

	dev1, err := env.mgr.BlockDevice(sb1.ID)
	if err != nil {
		t.Fatalf("BlockDevice sb1: %v", err)
	}
	payloadDir := t.TempDir()
	fileA := filepath.Join(payloadDir, "a.txt")
	if err := os.WriteFile(fileA, []byte("alpha-uncommitted\n"), 0o644); err != nil {
		t.Fatalf("WriteFile a.txt: %v", err)
	}
	mutateSandboxFS(t, dev1, []string{
		fmt.Sprintf("write %s /a.txt", fileA),
	})

	buildsBefore := env.countBuildCacheTasks(t)
	if err := env.mgr.Destroy(ctx, sb1.ID); err != nil {
		t.Fatalf("Destroy sb1: %v", err)
	}

	vm1, ok := env.mockVMM.VM(string(sb1.ID))
	if !ok {
		t.Fatalf("expected mock VM record for %s", sb1.ID)
	}
	if vm1.FreezeCount() == 0 {
		t.Fatalf("expected best-effort Freeze on RW teardown, got freezeCount=0")
	}

	commitsAfterDestroy, err := env.volumes.Log(ctx, sb1.VolumeID, sb1.Branch, volume.LogOptions{})
	if err != nil {
		t.Fatalf("Log after uncommitted destroy: %v", err)
	}
	if len(commitsAfterDestroy) != 1 {
		t.Fatalf("expected no new commit on uncommitted destroy, got %d commits", len(commitsAfterDestroy))
	}
	if gotBuilds := env.countBuildCacheTasks(t); gotBuilds != buildsBefore {
		t.Fatalf("expected zero translation/cache builds on uncommitted destroy: before=%d after=%d", buildsBefore, gotBuilds)
	}

	br, err := env.volumes.GetBranch(ctx, sb1.VolumeID, sb1.Branch)
	if err != nil {
		t.Fatalf("GetBranch: %v", err)
	}
	if !br.UpperDirty {
		t.Fatalf("expected branch UpperDirty=true after uncommitted RW destroy")
	}

	deltaDir := env.branchDeltaDir(sb1.VolumeID, sb1.Branch)
	for _, name := range []string{"state.json", "active.delta", "active.idx"} {
		if _, err := os.Stat(filepath.Join(deltaDir, name)); err != nil {
			t.Fatalf("expected persisted host delta file %s: %v", name, err)
		}
	}

	sb2, err := env.mgr.Create(ctx, sandbox.CreateOptions{
		Existing: &sandbox.ExistingVolumeSpec{
			VolumeID: sb1.VolumeID,
			Branch:   sb1.Branch,
		},
	})
	if err != nil {
		t.Fatalf("Create sb2: %v", err)
	}
	dev2, err := env.mgr.BlockDevice(sb2.ID)
	if err != nil {
		t.Fatalf("BlockDevice sb2: %v", err)
	}
	parsed2, err := ext4blk.ReadFS(dev2)
	if err != nil {
		t.Fatalf("ReadFS sb2: %v", err)
	}
	gotA, err := parsed2.ReadFile(parsed2.ByPath["/a.txt"])
	if err != nil || string(gotA) != "alpha-uncommitted\n" {
		t.Fatalf("restarted RW VM missing /a.txt: got=%q err=%v", string(gotA), err)
	}

	fileB := filepath.Join(payloadDir, "b.txt")
	if err := os.WriteFile(fileB, []byte("beta-after-restart\n"), 0o644); err != nil {
		t.Fatalf("WriteFile b.txt: %v", err)
	}
	mutateSandboxFS(t, dev2, []string{
		fmt.Sprintf("write %s /b.txt", fileB),
	})

	c1, err := env.mgr.Commit(ctx, sb2.ID, sandbox.CommitOptions{
		Message: "commit a and b",
		Author:  "tester",
	})
	if err != nil {
		t.Fatalf("Commit sb2: %v", err)
	}
	if _, err := env.volumes.WaitCommitReady(ctx, sb1.VolumeID, c1.ID); err != nil {
		t.Fatalf("WaitCommitReady c1: %v", err)
	}

	committedA, err := env.volumes.ReadFile(ctx, sb1.VolumeID, string(c1.ID), "/a.txt")
	if err != nil || string(committedA) != "alpha-uncommitted\n" {
		t.Fatalf("committed /a.txt mismatch: got=%q err=%v", string(committedA), err)
	}
	committedB, err := env.volumes.ReadFile(ctx, sb1.VolumeID, string(c1.ID), "/b.txt")
	if err != nil || string(committedB) != "beta-after-restart\n" {
		t.Fatalf("committed /b.txt mismatch: got=%q err=%v", string(committedB), err)
	}

	brAfterCommit, err := env.volumes.GetBranch(ctx, sb1.VolumeID, sb1.Branch)
	if err != nil {
		t.Fatalf("GetBranch after commit: %v", err)
	}
	if brAfterCommit.UpperDirty {
		t.Fatalf("expected branch UpperDirty=false after commit")
	}

	if err := env.mgr.Destroy(ctx, sb2.ID); err != nil {
		t.Fatalf("Destroy sb2 cleanly: %v", err)
	}
	if _, err := os.Stat(deltaDir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected clean destroy to remove host delta dir %s, got err=%v", deltaDir, err)
	}
}

func TestCommitThenUncommittedDeltaPreservedAndCommitC2(t *testing.T) {
	env := setupSandboxEnv(t, true, nil)
	ctx := context.Background()

	sb1, err := env.mgr.Create(ctx, sandbox.CreateOptions{
		NewVolume: &sandbox.NewRootfsVolumeSpec{
			ImageRef:   "bowl/base:v8",
			VolumeName: "commit-then-dirty-vol",
		},
	})
	if err != nil {
		t.Fatalf("Create sb1: %v", err)
	}

	dev1, err := env.mgr.BlockDevice(sb1.ID)
	if err != nil {
		t.Fatalf("BlockDevice sb1: %v", err)
	}
	payloadDir := t.TempDir()
	fileBase := filepath.Join(payloadDir, "c1.txt")
	if err := os.WriteFile(fileBase, []byte("from-commit-c1\n"), 0o644); err != nil {
		t.Fatalf("WriteFile c1.txt: %v", err)
	}
	mutateSandboxFS(t, dev1, []string{
		fmt.Sprintf("write %s /c1.txt", fileBase),
	})

	c1, err := env.mgr.Commit(ctx, sb1.ID, sandbox.CommitOptions{
		Message: "commit C1",
		Author:  "tester",
	})
	if err != nil {
		t.Fatalf("Commit C1: %v", err)
	}
	if _, err := env.volumes.WaitCommitReady(ctx, sb1.VolumeID, c1.ID); err != nil {
		t.Fatalf("WaitCommitReady C1: %v", err)
	}

	fileC := filepath.Join(payloadDir, "c.txt")
	if err := os.WriteFile(fileC, []byte("uncommitted-c-after-c1\n"), 0o644); err != nil {
		t.Fatalf("WriteFile c.txt: %v", err)
	}
	mutateSandboxFS(t, dev1, []string{
		fmt.Sprintf("write %s /c.txt", fileC),
	})

	if err := env.mgr.Destroy(ctx, sb1.ID); err != nil {
		t.Fatalf("Destroy sb1: %v", err)
	}

	br, err := env.volumes.GetBranch(ctx, sb1.VolumeID, sb1.Branch)
	if err != nil {
		t.Fatalf("GetBranch: %v", err)
	}
	if !br.UpperDirty || br.CommitID != c1.ID {
		t.Fatalf("expected branch at C1 with UpperDirty=true, got commit=%s dirty=%v", br.CommitID, br.UpperDirty)
	}

	sb2, err := env.mgr.Create(ctx, sandbox.CreateOptions{
		Existing: &sandbox.ExistingVolumeSpec{
			VolumeID: sb1.VolumeID,
			Branch:   sb1.Branch,
		},
	})
	if err != nil {
		t.Fatalf("Create sb2: %v", err)
	}
	if sb2.BaseCommitID != c1.ID {
		t.Fatalf("expected sb2 BaseCommitID=%s, got %s", c1.ID, sb2.BaseCommitID)
	}

	dev2, err := env.mgr.BlockDevice(sb2.ID)
	if err != nil {
		t.Fatalf("BlockDevice sb2: %v", err)
	}
	parsed2, err := ext4blk.ReadFS(dev2)
	if err != nil {
		t.Fatalf("ReadFS sb2: %v", err)
	}
	if got, err := parsed2.ReadFile(parsed2.ByPath["/c1.txt"]); err != nil || string(got) != "from-commit-c1\n" {
		t.Fatalf("sb2 missing /c1.txt: got=%q err=%v", string(got), err)
	}
	if got, err := parsed2.ReadFile(parsed2.ByPath["/c.txt"]); err != nil || string(got) != "uncommitted-c-after-c1\n" {
		t.Fatalf("sb2 missing /c.txt: got=%q err=%v", string(got), err)
	}

	c2, err := env.mgr.Commit(ctx, sb2.ID, sandbox.CommitOptions{
		Message: "commit C2",
		Author:  "tester",
	})
	if err != nil {
		t.Fatalf("Commit C2: %v", err)
	}
	if len(c2.ParentIDs) != 1 || c2.ParentIDs[0] != c1.ID {
		t.Fatalf("expected C2 parent=%s, got %v", c1.ID, c2.ParentIDs)
	}
	if _, err := env.volumes.WaitCommitReady(ctx, sb1.VolumeID, c2.ID); err != nil {
		t.Fatalf("WaitCommitReady C2: %v", err)
	}

	if got, err := env.volumes.ReadFile(ctx, sb1.VolumeID, string(c2.ID), "/c1.txt"); err != nil || string(got) != "from-commit-c1\n" {
		t.Fatalf("C2 /c1.txt mismatch: got=%q err=%v", string(got), err)
	}
	if got, err := env.volumes.ReadFile(ctx, sb1.VolumeID, string(c2.ID), "/c.txt"); err != nil || string(got) != "uncommitted-c-after-c1\n" {
		t.Fatalf("C2 /c.txt mismatch: got=%q err=%v", string(got), err)
	}

	if err := env.mgr.Destroy(ctx, sb2.ID); err != nil {
		t.Fatalf("Destroy sb2: %v", err)
	}
	deltaDir := env.branchDeltaDir(sb1.VolumeID, sb1.Branch)
	if _, err := os.Stat(deltaDir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected clean destroy after C2 to remove delta dir %s, got err=%v", deltaDir, err)
	}
}

func TestROSandboxSeesPersistedDeltaWithoutMutating(t *testing.T) {
	env := setupSandboxEnv(t, true, nil)
	ctx := context.Background()

	sbRW, err := env.mgr.Create(ctx, sandbox.CreateOptions{
		NewVolume: &sandbox.NewRootfsVolumeSpec{
			ImageRef:   "bowl/base:v8",
			VolumeName: "ro-delta-vol",
		},
	})
	if err != nil {
		t.Fatalf("Create sbRW: %v", err)
	}

	devRW, err := env.mgr.BlockDevice(sbRW.ID)
	if err != nil {
		t.Fatalf("BlockDevice sbRW: %v", err)
	}
	fileA := filepath.Join(t.TempDir(), "a.txt")
	if err := os.WriteFile(fileA, []byte("ro-visible-delta\n"), 0o644); err != nil {
		t.Fatalf("WriteFile a.txt: %v", err)
	}
	mutateSandboxFS(t, devRW, []string{
		fmt.Sprintf("write %s /a.txt", fileA),
	})
	if err := env.mgr.Destroy(ctx, sbRW.ID); err != nil {
		t.Fatalf("Destroy sbRW: %v", err)
	}

	deltaDir := env.branchDeltaDir(sbRW.VolumeID, sbRW.Branch)
	snapshotDeltaFiles := func() map[string][]byte {
		t.Helper()
		entries, err := os.ReadDir(deltaDir)
		if err != nil {
			t.Fatalf("ReadDir deltaDir: %v", err)
		}
		out := make(map[string][]byte, len(entries))
		for _, entry := range entries {
			raw, err := os.ReadFile(filepath.Join(deltaDir, entry.Name()))
			if err != nil {
				t.Fatalf("ReadFile %s: %v", entry.Name(), err)
			}
			out[entry.Name()] = raw
		}
		return out
	}
	beforeRO := snapshotDeltaFiles()

	sbRO, err := env.mgr.Create(ctx, sandbox.CreateOptions{
		Existing: &sandbox.ExistingVolumeSpec{
			VolumeID: sbRW.VolumeID,
			Branch:   sbRW.Branch,
			ReadOnly: true,
		},
	})
	if err != nil {
		t.Fatalf("Create sbRO: %v", err)
	}
	devRO, err := env.mgr.BlockDevice(sbRO.ID)
	if err != nil {
		t.Fatalf("BlockDevice sbRO: %v", err)
	}
	parsedRO, err := ext4blk.ReadFS(devRO)
	if err != nil {
		t.Fatalf("ReadFS sbRO: %v", err)
	}
	gotA, err := parsedRO.ReadFile(parsedRO.ByPath["/a.txt"])
	if err != nil || string(gotA) != "ro-visible-delta\n" {
		t.Fatalf("RO sandbox missing /a.txt: got=%q err=%v", string(gotA), err)
	}

	if err := env.mgr.Destroy(ctx, sbRO.ID); err != nil {
		t.Fatalf("Destroy sbRO: %v", err)
	}
	vmRO, ok := env.mockVMM.VM(string(sbRO.ID))
	if !ok {
		t.Fatalf("expected mock VM record for %s", sbRO.ID)
	}
	if vmRO.FreezeCount() != 0 {
		t.Fatalf("expected RO teardown not to call Freeze, got freezeCount=%d", vmRO.FreezeCount())
	}

	afterRO := snapshotDeltaFiles()
	if len(afterRO) != len(beforeRO) {
		t.Fatalf("RO sandbox altered delta dir file count: before=%d after=%d", len(beforeRO), len(afterRO))
	}
	for name, want := range beforeRO {
		if got, ok := afterRO[name]; !ok || !bytes.Equal(got, want) {
			t.Fatalf("RO sandbox mutated or deleted delta file %s", name)
		}
	}

	br, err := env.volumes.GetBranch(ctx, sbRW.VolumeID, sbRW.Branch)
	if err != nil {
		t.Fatalf("GetBranch: %v", err)
	}
	if !br.UpperDirty {
		t.Fatalf("expected branch UpperDirty=true preserved after RO sandbox destroy")
	}

	sbRW2, err := env.mgr.Create(ctx, sandbox.CreateOptions{
		Existing: &sandbox.ExistingVolumeSpec{
			VolumeID: sbRW.VolumeID,
			Branch:   sbRW.Branch,
		},
	})
	if err != nil {
		t.Fatalf("Create sbRW2: %v", err)
	}
	devRW2, err := env.mgr.BlockDevice(sbRW2.ID)
	if err != nil {
		t.Fatalf("BlockDevice sbRW2: %v", err)
	}
	parsedRW2, err := ext4blk.ReadFS(devRW2)
	if err != nil {
		t.Fatalf("ReadFS sbRW2: %v", err)
	}
	if got, err := parsedRW2.ReadFile(parsedRW2.ByPath["/a.txt"]); err != nil || string(got) != "ro-visible-delta\n" {
		t.Fatalf("subsequent RW sandbox missing /a.txt: got=%q err=%v", string(got), err)
	}
	if err := env.mgr.Destroy(ctx, sbRW2.ID); err != nil {
		t.Fatalf("Destroy sbRW2: %v", err)
	}
}

func TestDirtyDeltaBlocksMergeAndDiscardUpperCleansHostDelta(t *testing.T) {
	env := setupSandboxEnv(t, true, nil)
	ctx := context.Background()

	sb1, err := env.mgr.Create(ctx, sandbox.CreateOptions{
		NewVolume: &sandbox.NewRootfsVolumeSpec{
			ImageRef:   "bowl/base:v8",
			VolumeName: "dirty-merge-discard-vol",
		},
	})
	if err != nil {
		t.Fatalf("Create sb1: %v", err)
	}

	if _, err := env.volumes.CreateBranch(ctx, sb1.VolumeID, "feat", sb1.Branch); err != nil {
		t.Fatalf("CreateBranch feat: %v", err)
	}
	if err := env.volumes.WriteFile(ctx, sb1.VolumeID, "feat", "/feat.txt", []byte("from-feat\n"), volume.WritePathOptions{Mode: 0o644}); err != nil {
		t.Fatalf("WriteFile feat: %v", err)
	}
	featCommit, err := env.volumes.Commit(ctx, sb1.VolumeID, "feat", volume.CommitOptions{Message: "feat commit"})
	if err != nil {
		t.Fatalf("Commit feat: %v", err)
	}
	if _, err := env.volumes.WaitCommitReady(ctx, sb1.VolumeID, featCommit.ID); err != nil {
		t.Fatalf("WaitCommitReady feat: %v", err)
	}

	dev1, err := env.mgr.BlockDevice(sb1.ID)
	if err != nil {
		t.Fatalf("BlockDevice sb1: %v", err)
	}
	dirtyFile := filepath.Join(t.TempDir(), "dirty.txt")
	if err := os.WriteFile(dirtyFile, []byte("discard-me\n"), 0o644); err != nil {
		t.Fatalf("WriteFile dirty.txt: %v", err)
	}
	mutateSandboxFS(t, dev1, []string{
		fmt.Sprintf("write %s /dirty.txt", dirtyFile),
	})
	if err := env.mgr.Destroy(ctx, sb1.ID); err != nil {
		t.Fatalf("Destroy sb1: %v", err)
	}

	deltaDir := env.branchDeltaDir(sb1.VolumeID, sb1.Branch)
	if _, err := os.Stat(filepath.Join(deltaDir, "state.json")); err != nil {
		t.Fatalf("expected persisted delta state.json: %v", err)
	}

	if _, err := env.volumes.Merge(ctx, sb1.VolumeID, sb1.Branch, "feat", volume.MergeOptions{
		Message: "should be blocked by dirty upper",
	}); !errors.Is(err, volume.ErrUpperDirty) {
		t.Fatalf("expected volumes.Merge to return ErrUpperDirty, got %v", err)
	}

	discarded, err := env.volumes.DiscardUpper(ctx, sb1.VolumeID, sb1.Branch)
	if err != nil {
		t.Fatalf("DiscardUpper: %v", err)
	}
	if discarded.UpperDirty {
		t.Fatalf("expected UpperDirty=false after DiscardUpper")
	}
	if _, err := os.Stat(deltaDir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected DiscardUpper to remove host delta dir %s, got err=%v", deltaDir, err)
	}

	sbClean, err := env.mgr.Create(ctx, sandbox.CreateOptions{
		Existing: &sandbox.ExistingVolumeSpec{
			VolumeID: sb1.VolumeID,
			Branch:   sb1.Branch,
		},
	})
	if err != nil {
		t.Fatalf("Create sbClean: %v", err)
	}
	devClean, err := env.mgr.BlockDevice(sbClean.ID)
	if err != nil {
		t.Fatalf("BlockDevice sbClean: %v", err)
	}
	parsedClean, err := ext4blk.ReadFS(devClean)
	if err != nil {
		t.Fatalf("ReadFS sbClean: %v", err)
	}
	if _, exists := parsedClean.ByPath["/dirty.txt"]; exists {
		t.Fatalf("expected clean VM after DiscardUpper not to contain /dirty.txt")
	}
	if err := env.mgr.Destroy(ctx, sbClean.ID); err != nil {
		t.Fatalf("Destroy sbClean: %v", err)
	}

	mergeRes, err := env.volumes.Merge(ctx, sb1.VolumeID, sb1.Branch, "feat", volume.MergeOptions{
		Message: "merge after discard",
	})
	if err != nil {
		t.Fatalf("Merge after DiscardUpper: %v", err)
	}
	if _, err := env.volumes.WaitCommitReady(ctx, sb1.VolumeID, mergeRes.Commit.ID); err != nil {
		t.Fatalf("WaitCommitReady merge: %v", err)
	}
	gotFeat, err := env.volumes.ReadFile(ctx, sb1.VolumeID, sb1.Branch, "/feat.txt")
	if err != nil || string(gotFeat) != "from-feat\n" {
		t.Fatalf("merged /feat.txt mismatch: got=%q err=%v", string(gotFeat), err)
	}
}

func TestSandboxBootstrapEnvHardeningAndDialIngress(t *testing.T) {
	ctx := context.Background()
	masterKey := bytes.Repeat([]byte{0x33}, 32)
	env := setupSandboxEnv(t, true, &egress.ManagerOptions{
		MasterKey: masterKey,
		Isolator:  egress.NewLoopbackIsolator(),
	})

	if env.mgr.Egress() != env.egressMgr {
		t.Fatalf("Manager.Egress() mismatch")
	}

	if _, err := env.mgr.Create(ctx, sandbox.CreateOptions{
		NewVolume: &sandbox.NewRootfsVolumeSpec{
			ImageRef:   "bowl/base:v8",
			VolumeName: "bad-port-vol",
		},
		ExposedPorts: []uint16{5200},
	}); !errors.Is(err, sandbox.ErrInvalidInput) {
		t.Fatalf("expected ErrInvalidInput for ExposedPorts=[5200], got %v", err)
	}

	var capturedExecEnv []string
	env.mockVMM = vmm.NewMockDriver(vmm.MockHooks{
		OnExec: func(ctx context.Context, vm *vmm.MockVM, req agentproto.ExecRequest) (agentproto.ExecResponse, error) {
			capturedExecEnv = append([]string(nil), req.Env...)
			return agentproto.ExecResponse{ExitCode: 0}, nil
		},
		OnDialIngress: func(ctx context.Context, vm *vmm.MockVM, port uint32) (net.Conn, error) {
			if port != agentproto.IngressPort {
				return nil, fmt.Errorf("unexpected ingress port %d", port)
			}
			clientConn, serverConn := net.Pipe()
			go func() {
				defer serverConn.Close()
				var buf [64]byte
				n, err := serverConn.Read(buf[:])
				if err != nil {
					return
				}
				if string(buf[:n]) != "OPEN 8080\n" {
					_, _ = serverConn.Write([]byte("ERR denied\n"))
					return
				}
				_, _ = serverConn.Write([]byte("OK\n"))
				payload, _ := io.ReadAll(io.LimitReader(serverConn, 5))
				_, _ = serverConn.Write(append([]byte("pong:"), payload...))
			}()
			return clientConn, nil
		},
	})
	env.vmmDriver.Driver = env.mockVMM

	sb, err := env.mgr.Create(ctx, sandbox.CreateOptions{
		NewVolume: &sandbox.NewRootfsVolumeSpec{
			ImageRef:   "bowl/base:v8",
			VolumeName: "ingress-bootstrap-vol",
		},
		ExposedPorts: []uint16{8080},
	})
	if err != nil {
		t.Fatalf("Create sandbox: %v", err)
	}
	defer env.mgr.Destroy(ctx, sb.ID)

	mvm, ok := env.mockVMM.VM(string(sb.ID))
	if !ok {
		t.Fatalf("expected mock VM for %s", sb.ID)
	}
	if mvm.BootstrapCount() != 1 {
		t.Fatalf("expected Bootstrap called once, got %d", mvm.BootstrapCount())
	}
	bootReq, ok := mvm.LastBootstrap()
	if !ok || len(bootReq.ExposedPorts) != 1 || bootReq.ExposedPorts[0] != 8080 {
		t.Fatalf("unexpected BootstrapRequest: %+v", bootReq)
	}
	if len(bootReq.CACertPEM) == 0 {
		t.Fatalf("expected CACertPEM passed to Bootstrap")
	}
	if mvm.Config().GuestIP != sb.Egress.GuestIP || mvm.Config().HostIP != sb.Egress.HostIP {
		t.Fatalf("expected GuestIP/HostIP passed to VMM: got (%q,%q), want (%q,%q)",
			mvm.Config().GuestIP, mvm.Config().HostIP, sb.Egress.GuestIP, sb.Egress.HostIP)
	}

	if _, err := env.mgr.Exec(ctx, sb.ID, sandbox.ExecRequest{
		Command: "env",
		Env: []string{
			"USER_VAR=keep",
			"HTTP_PROXY=http://evil.local:1",
			"https_proxy=http://evil.local:2",
			"NO_PROXY=*",
			"SSL_CERT_FILE=/tmp/evil.pem",
		},
	}); err != nil {
		t.Fatalf("Exec: %v", err)
	}
	envMap := make(map[string]string)
	for _, kv := range capturedExecEnv {
		if k, v, ok := strings.Cut(kv, "="); ok {
			if strings.Contains(v, "evil") {
				t.Fatalf("evil override leaked into Exec env: %q", kv)
			}
			envMap[k] = v
		}
	}
	if envMap["USER_VAR"] != "keep" {
		t.Fatalf("expected USER_VAR=keep, got %+v", envMap)
	}
	if envMap["SSL_CERT_FILE"] != "/run/bowl-egress-ca.pem" ||
		envMap["NODE_EXTRA_CA_CERTS"] != "/run/bowl-egress-ca.pem" ||
		envMap["REQUESTS_CA_BUNDLE"] != "/run/bowl-egress-ca.pem" {
		t.Fatalf("missing CA env vars: %+v", envMap)
	}

	if _, err := env.mgr.DialIngress(ctx, sb.ID, 5200); !errors.Is(err, sandbox.ErrPortNotExposed) {
		t.Fatalf("DialIngress(5200) err = %v, want ErrPortNotExposed", err)
	}
	if _, err := env.mgr.DialIngress(ctx, sb.ID, 9090); !errors.Is(err, sandbox.ErrPortNotExposed) {
		t.Fatalf("DialIngress(9090) err = %v, want ErrPortNotExposed", err)
	}

	conn, err := env.mgr.DialIngress(ctx, sb.ID, 8080)
	if err != nil {
		t.Fatalf("DialIngress(8080): %v", err)
	}
	defer conn.Close()
	if _, err := conn.Write([]byte("hello")); err != nil {
		t.Fatalf("write ingress: %v", err)
	}
	reply, err := io.ReadAll(conn)
	if err != nil {
		t.Fatalf("read ingress: %v", err)
	}
	if string(reply) != "pong:hello" {
		t.Fatalf("ingress reply = %q, want pong:hello", string(reply))
	}
}

func TestIngressManagerProxyLifecycleAndFork(t *testing.T) {
	ctx := context.Background()
	env := setupSandboxEnv(t, true, nil)

	guestSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Has-Token", strconv.FormatBool(r.Header.Get(ingress.HeaderIngressToken) != ""))
		_, _ = io.WriteString(w, "hello-from-guest:"+r.URL.Path)
	}))
	defer guestSrv.Close()

	var failNextBootstrap atomic.Bool
	mockVMM := vmm.NewMockDriver(vmm.MockHooks{
		OnBootstrap: func(ctx context.Context, vm *vmm.MockVM, req agentproto.BootstrapRequest) (agentproto.BootstrapResponse, error) {
			if failNextBootstrap.Swap(false) {
				return agentproto.BootstrapResponse{}, errors.New("simulated bootstrap failure")
			}
			return agentproto.BootstrapResponse{ExposedPorts: req.ExposedPorts}, nil
		},
		OnDialIngress: func(ctx context.Context, vm *vmm.MockVM, port uint32) (net.Conn, error) {
			if port != agentproto.IngressPort {
				return nil, fmt.Errorf("unexpected ingress port %d", port)
			}
			clientConn, serverConn := net.Pipe()
			go func() {
				defer serverConn.Close()
				var (
					line []byte
					b    [1]byte
				)
				for len(line) < 64 {
					n, err := serverConn.Read(b[:])
					if n > 0 {
						line = append(line, b[0])
						if b[0] == '\n' {
							break
						}
					}
					if err != nil {
						return
					}
				}
				if string(line) != "OPEN 8080\n" {
					_, _ = io.WriteString(serverConn, "ERR denied\n")
					return
				}
				_, _ = io.WriteString(serverConn, "OK\n")
				upstream, err := net.Dial("tcp", guestSrv.Listener.Addr().String())
				if err != nil {
					return
				}
				defer upstream.Close()
				var wg sync.WaitGroup
				wg.Add(2)
				go func() {
					defer wg.Done()
					_, _ = io.Copy(upstream, serverConn)
					if tc, ok := upstream.(*net.TCPConn); ok {
						_ = tc.CloseWrite()
					}
				}()
				go func() {
					defer wg.Done()
					_, _ = io.Copy(serverConn, upstream)
				}()
				wg.Wait()
			}()
			return clientConn, nil
		},
	})

	routeStore := ingress.NewMemoryRouteStore()
	workDir, err := os.MkdirTemp("/tmp", "bowl-sb-ing-*")
	if err != nil {
		t.Fatalf("MkdirTemp workDir: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(workDir) })

	resolver := sandbox.ImageResolverFunc(func(ctx context.Context, imageRef string) (volume.RootfsSource, error) {
		return volume.RootfsSource{
			ImageRef:    imageRef,
			BaseLayerID: env.baseLayer,
			BaseUsage:   env.baseUsage,
		}, nil
	})

	ingMgr, err := sandbox.NewManager(sandbox.Options{
		Volumes:     env.volumes,
		Ingress:     routeStore,
		VMM:         mockVMM,
		BlockServer: env.blkDriver,
		Images:      resolver,
		WorkDir:     workDir,
		LeaseTTL:    3 * time.Second,
	})
	if err != nil {
		t.Fatalf("sandbox.NewManager: %v", err)
	}
	t.Cleanup(func() { _ = ingMgr.Close() })

	proxy, err := ingress.NewProxy(ingress.ServerOptions{
		SandboxDomain:     "sb.example.test",
		Store:             routeStore,
		Dialer:            ingMgr.IngressDialer(),
		AllowInsecureHTTP: true,
	})
	if err != nil {
		t.Fatalf("ingress.NewProxy: %v", err)
	}
	t.Cleanup(proxy.Close)

	secret := bytes.Repeat([]byte{0x41}, ingress.MinAuthSecretBytes)
	childSecret := bytes.Repeat([]byte{0x42}, ingress.MinAuthSecretBytes)

	volsBefore, err := env.volumes.ListVolumes(ctx)
	if err != nil {
		t.Fatalf("ListVolumes: %v", err)
	}

	if _, err := env.mgr.Create(ctx, sandbox.CreateOptions{
		NewVolume: &sandbox.NewRootfsVolumeSpec{
			ImageRef:   "bowl/base:v8",
			VolumeName: "no-store-vol",
		},
		ExposedPorts: []uint16{8080},
		Ingress:      &sandbox.IngressOptions{AuthSecret: secret},
	}); !errors.Is(err, sandbox.ErrInvalidInput) {
		t.Fatalf("Ingress without RouteStore err = %v, want ErrInvalidInput", err)
	}

	validationCases := []struct {
		name string
		opts sandbox.CreateOptions
	}{
		{
			name: "ingress without exposed ports",
			opts: sandbox.CreateOptions{
				ID: "sb-no-ports",
				NewVolume: &sandbox.NewRootfsVolumeSpec{
					ImageRef:   "bowl/base:v8",
					VolumeName: "no-ports-vol",
				},
				Ingress: &sandbox.IngressOptions{AuthSecret: secret},
			},
		},
		{
			name: "exposed ports without ingress fail-closed",
			opts: sandbox.CreateOptions{
				ID: "sb-fail-closed",
				NewVolume: &sandbox.NewRootfsVolumeSpec{
					ImageRef:   "bowl/base:v8",
					VolumeName: "fail-closed-vol",
				},
				ExposedPorts: []uint16{8080},
			},
		},
		{
			name: "short private auth secret",
			opts: sandbox.CreateOptions{
				ID: "sb-short-secret",
				NewVolume: &sandbox.NewRootfsVolumeSpec{
					ImageRef:   "bowl/base:v8",
					VolumeName: "short-secret-vol",
				},
				ExposedPorts: []uint16{8080},
				Ingress:      &sandbox.IngressOptions{AuthSecret: []byte("too-short")},
			},
		},
		{
			name: "non-dns sandbox id",
			opts: sandbox.CreateOptions{
				ID: "SB_Invalid_DNS",
				NewVolume: &sandbox.NewRootfsVolumeSpec{
					ImageRef:   "bowl/base:v8",
					VolumeName: "non-dns-vol",
				},
				ExposedPorts: []uint16{8080},
				Ingress:      &sandbox.IngressOptions{AuthSecret: secret},
			},
		},
	}
	for _, tc := range validationCases {
		if _, err := ingMgr.Create(ctx, tc.opts); !errors.Is(err, sandbox.ErrInvalidInput) {
			t.Fatalf("%s: Create err = %v, want ErrInvalidInput", tc.name, err)
		}
		if _, ok := routeStore.Lookup(string(tc.opts.ID)); ok {
			t.Fatalf("%s: unexpected route leaked for %s", tc.name, tc.opts.ID)
		}
	}

	volsAfterValidation, err := env.volumes.ListVolumes(ctx)
	if err != nil {
		t.Fatalf("ListVolumes after validation: %v", err)
	}
	if len(volsAfterValidation) != len(volsBefore) {
		t.Fatalf("early validation leaked volumes: before=%d after=%d", len(volsBefore), len(volsAfterValidation))
	}

	failNextBootstrap.Store(true)
	if _, err := ingMgr.Create(ctx, sandbox.CreateOptions{
		ID: "sb-boot-fail",
		NewVolume: &sandbox.NewRootfsVolumeSpec{
			ImageRef:   "bowl/base:v8",
			VolumeName: "boot-fail-vol",
		},
		ExposedPorts: []uint16{8080},
		Ingress:      &sandbox.IngressOptions{AuthSecret: secret},
	}); err == nil {
		t.Fatalf("expected Create to fail on Bootstrap error")
	}
	if _, ok := routeStore.Lookup("sb-boot-fail"); ok {
		t.Fatalf("bootstrap failure leaked route for sb-boot-fail")
	}
	volsAfterBootFail, err := env.volumes.ListVolumes(ctx)
	if err != nil {
		t.Fatalf("ListVolumes after bootstrap failure: %v", err)
	}
	if len(volsAfterBootFail) != len(volsBefore) {
		t.Fatalf("bootstrap failure leaked volumes: before=%d after=%d", len(volsBefore), len(volsAfterBootFail))
	}

	sb, err := ingMgr.Create(ctx, sandbox.CreateOptions{
		NewVolume: &sandbox.NewRootfsVolumeSpec{
			ImageRef:   "bowl/base:v8",
			VolumeName: "ingress-live-vol",
		},
		ExposedPorts: []uint16{8080},
		Ingress: &sandbox.IngressOptions{
			AuthSecret: secret,
			MaxConns:   8,
		},
	})
	if err != nil {
		t.Fatalf("Create with Ingress: %v", err)
	}

	route, ok := routeStore.Lookup(string(sb.ID))
	if !ok {
		t.Fatalf("expected route registered for %s", sb.ID)
	}
	if route.Public || route.MaxConns != 8 {
		t.Fatalf("unexpected registered route: %+v", route)
	}
	if _, exposed := route.ExposedPorts[8080]; !exposed {
		t.Fatalf("expected port 8080 exposed in route: %+v", route.ExposedPorts)
	}

	parentURL := "http://8080-" + string(sb.ID) + ".sb.example.test/hello"
	unauthRec := httptest.NewRecorder()
	proxy.ServeHTTP(unauthRec, httptest.NewRequest(http.MethodGet, parentURL, nil))
	if unauthRec.Code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated request status = %d, want 401", unauthRec.Code)
	}

	parentToken, err := ingress.SignToken(secret, string(sb.ID), time.Now().Add(time.Minute))
	if err != nil {
		t.Fatalf("SignToken parent: %v", err)
	}
	authReq := httptest.NewRequest(http.MethodGet, parentURL, nil)
	authReq.Header.Set(ingress.HeaderIngressToken, parentToken)
	authRec := httptest.NewRecorder()
	proxy.ServeHTTP(authRec, authReq)
	if authRec.Code != http.StatusOK {
		t.Fatalf("authenticated request status = %d body=%q, want 200", authRec.Code, authRec.Body.String())
	}
	if authRec.Body.String() != "hello-from-guest:/hello" {
		t.Fatalf("authenticated response body = %q, want hello-from-guest:/hello", authRec.Body.String())
	}
	if authRec.Header().Get("X-Has-Token") != "false" {
		t.Fatalf("expected ingress token stripped before guest, got X-Has-Token=%q", authRec.Header().Get("X-Has-Token"))
	}

	child, err := ingMgr.Fork(ctx, sb.ID, sandbox.ForkOptions{
		NewBranch:    "ingress-child",
		ExposedPorts: []uint16{8080},
		Ingress: &sandbox.IngressOptions{
			AuthSecret: childSecret,
			MaxConns:   12,
		},
	})
	if err != nil {
		t.Fatalf("Fork with Ingress: %v", err)
	}
	childRoute, ok := routeStore.Lookup(string(child.ID))
	if !ok || childRoute.MaxConns != 12 || childRoute.Public {
		t.Fatalf("unexpected forked child route: ok=%v route=%+v", ok, childRoute)
	}

	childToken, err := ingress.SignToken(childSecret, string(child.ID), time.Now().Add(time.Minute))
	if err != nil {
		t.Fatalf("SignToken child: %v", err)
	}
	childURL := "http://8080-" + string(child.ID) + ".sb.example.test/child"
	childReq := httptest.NewRequest(http.MethodGet, childURL, nil)
	childReq.Header.Set(ingress.HeaderIngressToken, childToken)
	childRec := httptest.NewRecorder()
	proxy.ServeHTTP(childRec, childReq)
	if childRec.Code != http.StatusOK || childRec.Body.String() != "hello-from-guest:/child" {
		t.Fatalf("forked child ingress status=%d body=%q, want 200 hello-from-guest:/child", childRec.Code, childRec.Body.String())
	}

	if err := ingMgr.Destroy(ctx, child.ID); err != nil {
		t.Fatalf("Destroy child: %v", err)
	}
	if _, ok := routeStore.Lookup(string(child.ID)); ok {
		t.Fatalf("expected child route unregistered after Destroy")
	}
	afterChildDestroyReq := httptest.NewRequest(http.MethodGet, childURL, nil)
	afterChildDestroyReq.Header.Set(ingress.HeaderIngressToken, childToken)
	afterChildDestroyRec := httptest.NewRecorder()
	proxy.ServeHTTP(afterChildDestroyRec, afterChildDestroyReq)
	if afterChildDestroyRec.Code != http.StatusNotFound {
		t.Fatalf("request after child Destroy status = %d, want 404", afterChildDestroyRec.Code)
	}

	if err := ingMgr.Destroy(ctx, sb.ID); err != nil {
		t.Fatalf("Destroy parent: %v", err)
	}
	if _, ok := routeStore.Lookup(string(sb.ID)); ok {
		t.Fatalf("expected parent route unregistered after Destroy")
	}
	afterDestroyReq := httptest.NewRequest(http.MethodGet, parentURL, nil)
	afterDestroyReq.Header.Set(ingress.HeaderIngressToken, parentToken)
	afterDestroyRec := httptest.NewRecorder()
	proxy.ServeHTTP(afterDestroyRec, afterDestroyReq)
	if afterDestroyRec.Code != http.StatusNotFound {
		t.Fatalf("request after parent Destroy status = %d, want 404", afterDestroyRec.Code)
	}
}
