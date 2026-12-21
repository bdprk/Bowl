package volume

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/starsrc/bowl/internal/layer"
	"github.com/starsrc/bowl/internal/volume/ext4blk"
	"github.com/starsrc/bowl/internal/volume/ext4meta"
	"github.com/starsrc/bowl/internal/volume/metadata/sqlcgen"
)

var _ ext4blk.UpperWriter = (*Upper)(nil)

const (
	branchDeltaStateFile = "state.json"
	blockCleanupTimeout  = 10 * time.Second
)

type branchDeltaState struct {
	ImageLayerID layer.LayerID          `json:"image_layer_id"`
	BaseCommitID CommitID               `json:"base_commit_id"`
	BaseLayerID  layer.LayerID          `json:"base_layer_id"`
	LastManifest *ext4meta.BaseManifest `json:"last_manifest"`
}

type BlockMount struct {
	store          *pgStore
	readOnly       bool
	branchDeltaDir string
	sharedImg      *ext4blk.SharedImage
	cow            *ext4blk.CoWDevice

	mu           sync.Mutex
	mount        Mount
	imageLayerID layer.LayerID
	baseCommitID CommitID
	baseLayerID  layer.LayerID
	lastManifest *ext4meta.BaseManifest
	closed       bool
}

func (s *pgStore) OpenBlockMount(ctx context.Context, opts AcquireMountOptions) (*BlockMount, error) {
	if ctx == nil {
		return nil, ErrNilContext
	}
	if s.imgCache == nil || s.blockDataDir == "" {
		return nil, fmt.Errorf("%w: BlockDataDir must be configured for OpenBlockMount", ErrInvalidInput)
	}

	mount, err := s.AcquireMount(ctx, opts)
	if err != nil {
		return nil, err
	}

	var (
		sharedImg *ext4blk.SharedImage
		cow       *ext4blk.CoWDevice
		committed bool
	)
	defer func() {
		if committed {
			return
		}
		if cow != nil {
			_ = cow.Close()
		}
		if sharedImg != nil {
			_ = sharedImg.Release()
		}
		cleanCtx, cancel := context.WithTimeout(context.Background(), blockCleanupTimeout)
		_ = s.ReleaseMount(cleanCtx, mount.ID)
		cancel()
	}()

	readOnly := opts.Mode == MountModeRO
	deltaDir := s.branchDeltaDir(mount.VolumeID, mount.Branch)
	devID := opts.HolderID
	if devID == "" {
		devID = string(mount.ID)
	}

	state, hasState, err := readBranchDeltaState(deltaDir)
	if err != nil {
		return nil, err
	}

	reuseDelta := hasState && state.BaseCommitID == mount.CommitID && state.ImageLayerID != ""
	imageLayerID := mount.LayerID
	if reuseDelta {
		imageLayerID = state.ImageLayerID
	} else if !readOnly {
		if err := os.RemoveAll(deltaDir); err != nil {
			return nil, err
		}
		if err := os.MkdirAll(deltaDir, 0o755); err != nil {
			return nil, err
		}
	}

	sharedImg, err = s.imgCache.Acquire(ctx, imageLayerID, func(loadCtx context.Context) (*ext4meta.Bundle, error) {
		return s.loadExt4Meta(loadCtx, imageLayerID)
	}, s)
	if err != nil {
		return nil, err
	}

	cowOpts := ext4blk.CoWDeviceOptions{
		DirectIO:           s.blockDirectIO,
		Logger:             s.logger,
		SlowBlockThreshold: s.slowBlockThreshold,
		Stats:              s.imgCache.IOStatsPtr(),
	}
	if reuseDelta {
		cow, err = ext4blk.OpenCoWDeviceWithOptions(sharedImg, deltaDir, devID, readOnly, cowOpts)
	} else {
		cow, err = ext4blk.NewCoWDeviceWithOptions(sharedImg, deltaDir, devID, readOnly, cowOpts)
	}
	if err != nil {
		return nil, mapExt4BlkErr(err)
	}

	lastManifest := sharedImg.BaseManifest()
	if reuseDelta && state.LastManifest != nil {
		lastManifest = state.LastManifest
	}

	bm := &BlockMount{
		store:          s,
		readOnly:       readOnly,
		branchDeltaDir: deltaDir,
		sharedImg:      sharedImg,
		cow:            cow,
		mount:          mount,
		imageLayerID:   imageLayerID,
		baseCommitID:   mount.CommitID,
		baseLayerID:    mount.LayerID,
		lastManifest:   lastManifest,
	}
	committed = true
	return bm, nil
}

func (b *BlockMount) ReadAt(p []byte, off int64) (int, error) {
	n, err := b.cow.ReadAt(p, off)
	return n, mapExt4BlkErr(err)
}

func (b *BlockMount) WriteAt(p []byte, off int64) (int, error) {
	n, err := b.cow.WriteAt(p, off)
	return n, mapExt4BlkErr(err)
}

func (b *BlockMount) Flush() error {
	return mapExt4BlkErr(b.cow.Flush())
}

func (b *BlockMount) Discard(off, length int64) error {
	return mapExt4BlkErr(b.cow.Discard(off, length))
}

func (b *BlockMount) Size() int64       { return b.cow.Size() }
func (b *BlockMount) BlockSize() uint32 { return b.cow.BlockSize() }
func (b *BlockMount) ReadOnly() bool    { return b.cow.ReadOnly() }
func (b *BlockMount) ID() string        { return b.cow.ID() }

func (b *BlockMount) Mount() Mount {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.mount
}

func (b *BlockMount) BaseCommitID() CommitID {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.baseCommitID
}

func (b *BlockMount) BaseLayerID() layer.LayerID {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.baseLayerID
}

func (b *BlockMount) Heartbeat(ctx context.Context, ttl time.Duration) (Mount, error) {
	if ctx == nil {
		return Mount{}, ErrNilContext
	}
	b.mu.Lock()
	closed := b.closed
	mountID := b.mount.ID
	b.mu.Unlock()
	if closed {
		return Mount{}, ErrNotFound
	}
	m, err := b.store.HeartbeatMount(ctx, mountID, ttl)
	if err != nil {
		return Mount{}, err
	}
	b.mu.Lock()
	b.mount = m
	b.mu.Unlock()
	return m, nil
}

func (b *BlockMount) Snapshot() (*ext4blk.FrozenSnapshot, error) {
	if b.readOnly {
		return nil, ErrReadOnly
	}
	snap, err := b.cow.Snapshot()
	if err != nil {
		return nil, mapExt4BlkErr(err)
	}
	return snap, nil
}

func (b *BlockMount) AbortSnapshot(snap *ext4blk.FrozenSnapshot) error {
	return mapExt4BlkErr(b.cow.AbortSnapshot(snap))
}

func (b *BlockMount) Commit(ctx context.Context, snap *ext4blk.FrozenSnapshot, opts CommitOptions) (Commit, error) {
	if ctx == nil {
		return Commit{}, ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return Commit{}, err
	}
	if b.readOnly {
		return Commit{}, ErrReadOnly
	}
	if snap == nil {
		return Commit{}, fmt.Errorf("%w: snapshot must not be nil", ErrInvalidInput)
	}

	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return Commit{}, ErrUpperClosed
	}

	upper, err := b.store.Upper(ctx, b.mount.VolumeID, b.mount.Branch)
	if err != nil {
		return Commit{}, err
	}
	defer func() {
		_ = upper.Close(context.Background())
	}()

	nextManifest, err := ext4blk.ReplayDiffToUpper(ctx, upper, b.lastManifest, snap)
	if err != nil {
		return Commit{}, mapExt4BlkErr(err)
	}
	if err := upper.Close(ctx); err != nil {
		return Commit{}, err
	}

	commitOpts := opts
	if commitOpts.ExpectedParent == "" {
		commitOpts.ExpectedParent = b.baseCommitID
	}
	commit, err := b.store.Commit(ctx, b.mount.VolumeID, b.mount.Branch, commitOpts)
	if err != nil {
		return Commit{}, err
	}

	if err := b.cow.CommitSnapshot(snap); err != nil {
		return commit, mapExt4BlkErr(err)
	}
	b.baseCommitID = commit.ID
	b.baseLayerID = commit.LayerID
	b.lastManifest = nextManifest
	return commit, nil
}

func (b *BlockMount) Close(ctx context.Context) error {
	if ctx == nil {
		return ErrNilContext
	}

	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return nil
	}
	b.closed = true
	mountID := b.mount.ID
	volID := b.mount.VolumeID
	branch := b.mount.Branch
	readOnly := b.readOnly
	deltaDir := b.branchDeltaDir
	hasDelta := !readOnly && b.cow.HasMeaningfulUncommittedDelta()
	state := branchDeltaState{
		ImageLayerID: b.imageLayerID,
		BaseCommitID: b.baseCommitID,
		BaseLayerID:  b.baseLayerID,
		LastManifest: b.lastManifest,
	}
	b.mu.Unlock()

	var firstErr error
	recordErr := func(err error) {
		if err != nil && firstErr == nil {
			firstErr = err
		}
	}

	opCtx := ctx
	var cancel context.CancelFunc
	if opCtx.Err() != nil {
		opCtx, cancel = context.WithTimeout(context.Background(), blockCleanupTimeout)
		defer cancel()
	}

	if !readOnly && hasDelta {
		if err := writeBranchDeltaState(deltaDir, state); err != nil {
			recordErr(err)
			recordErr(b.cow.Close())
		} else {
			recordErr(mapExt4BlkErr(b.cow.Detach()))
			_, err := b.store.queries.MarkBranchUpperDirty(opCtx, sqlcgen.MarkBranchUpperDirtyParams{
				VolumeID:    string(volID),
				Name:        branch,
				UpdatedAtNs: b.store.nowNS(),
			})
			recordErr(err)
		}
	} else if !readOnly {
		recordErr(mapExt4BlkErr(b.cow.Close()))
		if deltaDir != "" {
			if err := os.RemoveAll(deltaDir); err != nil && !errors.Is(err, os.ErrNotExist) {
				recordErr(err)
			}
		}
	} else {
		recordErr(mapExt4BlkErr(b.cow.Close()))
	}

	recordErr(b.sharedImg.Release())
	recordErr(b.store.ReleaseMount(opCtx, mountID))
	return firstErr
}

func mapExt4BlkErr(err error) error {
	if err == nil {
		return nil
	}
	switch {
	case errors.Is(err, ext4blk.ErrQuotaExceeded):
		return fmt.Errorf("%w: %w", ErrQuotaExceeded, err)
	case errors.Is(err, ext4blk.ErrReadOnly):
		return fmt.Errorf("%w: %w", ErrReadOnly, err)
	case errors.Is(err, ext4blk.ErrNilContext):
		return fmt.Errorf("%w: %w", ErrNilContext, err)
	case errors.Is(err, ext4blk.ErrInvalidInput):
		return fmt.Errorf("%w: %w", ErrInvalidInput, err)
	default:
		return err
	}
}

func readBranchDeltaState(dir string) (branchDeltaState, bool, error) {
	if dir == "" {
		return branchDeltaState{}, false, nil
	}
	raw, err := os.ReadFile(filepath.Join(dir, branchDeltaStateFile))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return branchDeltaState{}, false, nil
		}
		return branchDeltaState{}, false, err
	}
	var st branchDeltaState
	if err := json.Unmarshal(raw, &st); err != nil {
		return branchDeltaState{}, false, fmt.Errorf("volume: decode branch delta state: %w", err)
	}
	return st, true, nil
}

func writeBranchDeltaState(dir string, st branchDeltaState) error {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	raw, err := json.Marshal(st)
	if err != nil {
		return fmt.Errorf("volume: encode branch delta state: %w", err)
	}
	dst := filepath.Join(dir, branchDeltaStateFile)
	tmp, err := os.CreateTemp(dir, "state-*.tmp")
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	cleanupTmp := true
	defer func() {
		if cleanupTmp {
			_ = os.Remove(tmpPath)
		}
	}()
	if _, err := tmp.Write(raw); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpPath, dst); err != nil {
		return err
	}
	cleanupTmp = false
	return nil
}
