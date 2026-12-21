package volume

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/starsrc/bowl/internal/layer"
	"github.com/starsrc/bowl/internal/objectstore"
	"github.com/starsrc/bowl/internal/volume/ext4blk"
	"github.com/starsrc/bowl/internal/volume/metadata"
	"github.com/starsrc/bowl/internal/volume/metadata/sqlcgen"
)

const (
	DefaultVolumeMaxBytes int64 = 16 << 30
	DefaultMountTTL             = 60 * time.Second
)

type VolumeKind string

const (
	VolumeKindData   VolumeKind = "data"
	VolumeKindRootfs VolumeKind = "rootfs"
)

type CommitStatus string

const (
	CommitStatusProcessing CommitStatus = "processing"
	CommitStatusSuccess    CommitStatus = "success"
	CommitStatusFailed     CommitStatus = "failed"
)

type MountMode string

const (
	MountModeRO MountMode = "ro"
	MountModeRW MountMode = "rw"
)

type MountHolderKind string

const (
	MountHolderSandbox MountHolderKind = "sandbox"
	MountHolderFUSE    MountHolderKind = "fuse"
)

type CommitCacheSpec struct {
	VolumeID          VolumeID
	CommitID          CommitID
	LayerID           layer.LayerID
	ParentLayerID     layer.LayerID
	DiskSizeBytes     int64
	ParentCacheTaskID string
}

type ReclaimTarget struct {
	LayerID     layer.LayerID
	CacheTaskID string
}

type Outbox interface {
	OnCommitCreatedTx(ctx context.Context, tx pgx.Tx, spec CommitCacheSpec) (string, error)
	OnLayersUnreferencedTx(ctx context.Context, tx pgx.Tx, targets []ReclaimTarget) error
	OnLayerOrphaned(ctx context.Context, layerID layer.LayerID)
}

type Options struct {
	DB                    *pgxpool.Pool
	Layers                layer.Store
	Objects               objectstore.Store
	Outbox                Outbox
	BlockDataDir          string
	BlockDirectIO         bool
	MaxCachedImages       int
	DefaultVolumeMaxBytes int64
	SkipMigrate           bool
	Logger                *slog.Logger
	SlowBlockThreshold    time.Duration
}

type Usage struct {
	Bytes int64
	Files int64
}

type Quota struct {
	MaxBytes int64
	MaxFiles int64
}

type RootfsSource struct {
	ImageRef    string
	BaseLayerID layer.LayerID
	BaseUsage   Usage
}

type Volume struct {
	ID            VolumeID
	Name          string
	Kind          VolumeKind
	ImageRef      string
	DefaultBranch string
	Quota         Quota
	CreatedAt     time.Time
	UpdatedAt     time.Time
}

type Commit struct {
	ID            CommitID
	VolumeID      VolumeID
	LayerID       layer.LayerID
	ParentIDs     []CommitID
	MergedSubpath string
	Message       string
	Author        string
	Usage         Usage
	Status        CommitStatus
	CacheTaskID   string
	StatusError   string
	CreatedAt     time.Time
}

type Branch struct {
	VolumeID     VolumeID
	Name         string
	CommitID     CommitID
	UpperLayerID layer.LayerID
	UpperUsage   Usage
	UpperDirty   bool
	CreatedAt    time.Time
	UpdatedAt    time.Time
}

type Tag struct {
	VolumeID  VolumeID
	Name      string
	CommitID  CommitID
	Message   string
	CreatedAt time.Time
}

type Mount struct {
	ID           MountID
	VolumeID     VolumeID
	Branch       string
	CommitID     CommitID
	LayerID      layer.LayerID
	UpperLayerID layer.LayerID
	UpperDirty   bool
	Mode         MountMode
	HolderKind   MountHolderKind
	HolderID     string
	Subpath      string
	RootIno      layer.Ino
	CreatedAt    time.Time
	HeartbeatAt  time.Time
	ExpiresAt    time.Time
}

type AcquireMountOptions struct {
	VolumeID   VolumeID
	Branch     string
	Mode       MountMode
	HolderKind MountHolderKind
	HolderID   string
	Subpath    string
	TTL        time.Duration
}

type CreateVolumeOptions struct {
	ID            VolumeID
	Name          string
	Kind          VolumeKind
	Rootfs        *RootfsSource
	DefaultBranch string
	Quota         Quota
	Message       string
	Author        string
}

type LogOptions struct {
	Limit  int
	Offset int
}

type ResetBranchOptions struct {
	Prune bool
}

type CommitOptions struct {
	ExpectedParent CommitID
	Message        string
	Author         string
}

type MergeOptions struct {
	Strategy      ConflictStrategy
	NoFastForward bool
	Message       string
	Author        string
}

type MergeResult struct {
	Commit          Commit
	FastForward     bool
	AlreadyUpToDate bool
}

type WritePathOptions struct {
	Mode uint32
}

type Store interface {
	Close() error

	CreateVolume(ctx context.Context, opts CreateVolumeOptions) (Volume, Commit, error)
	GetVolume(ctx context.Context, id VolumeID) (Volume, error)
	ListVolumes(ctx context.Context) ([]Volume, error)
	UpdateQuota(ctx context.Context, id VolumeID, quota Quota) (Volume, error)
	DeleteVolume(ctx context.Context, id VolumeID) error

	ResolveRef(ctx context.Context, volID VolumeID, ref string) (Commit, error)
	GetCommit(ctx context.Context, volID VolumeID, commitID CommitID) (Commit, error)
	Log(ctx context.Context, volID VolumeID, ref string, opts LogOptions) ([]Commit, error)
	MarkCommitReady(ctx context.Context, volID VolumeID, commitID CommitID) error
	MarkCommitFailed(ctx context.Context, volID VolumeID, commitID CommitID, reason string) error
	ResetCommitForRetry(ctx context.Context, volID VolumeID, commitID CommitID, allowProcessing bool, beforeCommit func(ctx context.Context, tx pgx.Tx, c Commit) error) (Commit, error)
	WaitCommitReady(ctx context.Context, volID VolumeID, commitID CommitID) (Commit, error)
	BuildLayerCache(ctx context.Context, req LayerCacheBuildRequest) (LayerCacheBuildStats, error)
	ReclaimLayer(ctx context.Context, layerID layer.LayerID) error
	ReadExtent(ctx context.Context, ext layer.FileExtent, dst []byte, relOff int64) (int, error)
	ReadExtentBatch(ctx context.Context, reqs []layer.ExtentReadRequest) ([]layer.ExtentReadResult, error)
	LoadRawTree(ctx context.Context, layerID layer.LayerID) ([]layer.ExportedInode, error)

	CreateBranch(ctx context.Context, volID VolumeID, name, fromRef string) (Branch, error)
	GetBranch(ctx context.Context, volID VolumeID, name string) (Branch, error)
	ListBranches(ctx context.Context, volID VolumeID) ([]Branch, error)
	ResetBranch(ctx context.Context, volID VolumeID, name, targetRef string, opts ResetBranchOptions) (Branch, error)
	DeleteBranch(ctx context.Context, volID VolumeID, name string) error

	CreateTag(ctx context.Context, volID VolumeID, name, targetRef, message string) (Tag, error)
	GetTag(ctx context.Context, volID VolumeID, name string) (Tag, error)
	ListTags(ctx context.Context, volID VolumeID) ([]Tag, error)
	DeleteTag(ctx context.Context, volID VolumeID, name string) error

	AcquireMount(ctx context.Context, opts AcquireMountOptions) (Mount, error)
	HeartbeatMount(ctx context.Context, id MountID, ttl time.Duration) (Mount, error)
	ReleaseMount(ctx context.Context, id MountID) error
	ListMounts(ctx context.Context, volID VolumeID) ([]Mount, error)
	OpenBlockMount(ctx context.Context, opts AcquireMountOptions) (*BlockMount, error)
	FuseMount(ctx context.Context, volID VolumeID, id MountID) (FuseMount, error)

	Upper(ctx context.Context, volID VolumeID, branch string) (*Upper, error)
	DiscardUpper(ctx context.Context, volID VolumeID, branch string) (Branch, error)
	Commit(ctx context.Context, volID VolumeID, branch string, opts CommitOptions) (Commit, error)

	Diff(ctx context.Context, volID VolumeID, baseRef, targetRef, subpath string) ([]layer.DiffEntry, error)
	Merge(ctx context.Context, volID VolumeID, targetBranch, sourceRef string, opts MergeOptions) (MergeResult, error)
	MergeSubpath(ctx context.Context, volID VolumeID, targetBranch, sourceRef, subpath string, opts MergeOptions) (MergeResult, error)

	StatPath(ctx context.Context, volID VolumeID, ref, path string) (layer.Attr, error)
	ReadDir(ctx context.Context, volID VolumeID, ref, path string) ([]layer.DirEntry, error)
	ReadFile(ctx context.Context, volID VolumeID, ref, path string) ([]byte, error)
	WriteFile(ctx context.Context, volID VolumeID, branch, path string, data []byte, opts WritePathOptions) error
	DeletePath(ctx context.Context, volID VolumeID, branch, path string) error
}

type pgStore struct {
	db                    *pgxpool.Pool
	layers                layer.Store
	objects               objectstore.Store
	outbox                Outbox
	blockDataDir          string
	blockDirectIO         bool
	imgCache              *ext4blk.ImageCache
	queries               *sqlcgen.Queries
	defaultVolumeMaxBytes int64
	logger                *slog.Logger
	slowBlockThreshold    time.Duration
	now                   func() time.Time

	buildMu    sync.Mutex
	buildLocks map[layer.LayerID]*buildLockEntry

	fuseLifecycleMu sync.Mutex
	fuseMu          sync.RWMutex
	fuseMounts      map[MountID]*fuseSession
}

func Migrate(ctx context.Context, db *pgxpool.Pool) error {
	if ctx == nil {
		return ErrNilContext
	}
	if err := metadata.Migrate(ctx, db); err != nil {
		if errors.Is(err, metadata.ErrNilContext) {
			return fmt.Errorf("%w: %w", ErrNilContext, err)
		}
		if errors.Is(err, metadata.ErrInvalidInput) {
			return fmt.Errorf("%w: %w", ErrInvalidInput, err)
		}
		return err
	}
	return nil
}

func New(ctx context.Context, opts Options) (Store, error) {
	if ctx == nil {
		return nil, ErrNilContext
	}
	if opts.DB == nil {
		return nil, fmt.Errorf("%w: DB must not be nil", ErrInvalidInput)
	}
	if opts.Layers == nil {
		return nil, fmt.Errorf("%w: Layers must not be nil", ErrInvalidInput)
	}
	if opts.Objects == nil {
		return nil, fmt.Errorf("%w: Objects must not be nil", ErrInvalidInput)
	}
	if opts.DefaultVolumeMaxBytes < 0 {
		return nil, fmt.Errorf("%w: DefaultVolumeMaxBytes must not be negative", ErrInvalidInput)
	}
	if opts.MaxCachedImages < 0 {
		return nil, fmt.Errorf("%w: MaxCachedImages must not be negative", ErrInvalidInput)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !opts.SkipMigrate {
		if err := Migrate(ctx, opts.DB); err != nil {
			return nil, err
		}
	}
	defaultMaxBytes := opts.DefaultVolumeMaxBytes
	if defaultMaxBytes == 0 {
		defaultMaxBytes = DefaultVolumeMaxBytes
	}
	blockDataDir := strings.TrimSpace(opts.BlockDataDir)
	var imgCache *ext4blk.ImageCache
	if blockDataDir != "" {
		if err := os.MkdirAll(filepath.Join(blockDataDir, "branch-deltas"), 0o755); err != nil {
			return nil, err
		}
		maxCached := opts.MaxCachedImages
		if maxCached == 0 {
			maxCached = ext4blk.DefaultMaxIdleImages
		}
		var err error
		imgCache, err = ext4blk.NewImageCache(filepath.Join(blockDataDir, "image-cache"), maxCached)
		if err != nil {
			return nil, err
		}
	}
	logger := opts.Logger
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	return &pgStore{
		db:                    opts.DB,
		layers:                opts.Layers,
		objects:               opts.Objects,
		outbox:                opts.Outbox,
		blockDataDir:          blockDataDir,
		blockDirectIO:         opts.BlockDirectIO,
		imgCache:              imgCache,
		queries:               sqlcgen.New(opts.DB),
		defaultVolumeMaxBytes: defaultMaxBytes,
		logger:                logger,
		slowBlockThreshold:    opts.SlowBlockThreshold,
		now:                   time.Now,
		buildLocks:            make(map[layer.LayerID]*buildLockEntry),
		fuseMounts:            make(map[MountID]*fuseSession),
	}, nil
}

func (s *pgStore) Close() error {
	var firstErr error
	recordErr := func(err error) {
		if err != nil && firstErr == nil {
			firstErr = err
		}
	}

	s.fuseLifecycleMu.Lock()
	s.fuseMu.Lock()
	sessions := make([]*fuseSession, 0, len(s.fuseMounts))
	for id, sess := range s.fuseMounts {
		sessions = append(sessions, sess)
		delete(s.fuseMounts, id)
	}
	s.fuseMu.Unlock()

	closeCtx, cancel := context.WithTimeout(context.Background(), blockCleanupTimeout)
	defer cancel()
	for _, sess := range sessions {
		recordErr(sess.close(closeCtx))
	}
	s.fuseLifecycleMu.Unlock()

	if s.imgCache != nil {
		recordErr(s.imgCache.Close())
	}
	return firstErr
}

func (s *pgStore) nowNS() int64 {
	return s.now().UTC().UnixNano()
}

func (s *pgStore) normalizeQuota(q Quota) Quota {
	if q.MaxBytes == 0 {
		q.MaxBytes = s.defaultVolumeMaxBytes
	}
	return q
}

func (s *pgStore) diskSizeBytes(maxBytes int64) int64 {
	if maxBytes > 0 {
		return maxBytes
	}
	return s.defaultVolumeMaxBytes
}

func (s *pgStore) branchDeltaDir(volID VolumeID, branch string) string {
	if s.blockDataDir == "" {
		return ""
	}
	sum := sha256.Sum256([]byte(branch))
	branchHash := hex.EncodeToString(sum[:])[:16]
	return filepath.Join(s.blockDataDir, "branch-deltas", string(volID), branchHash)
}

func (s *pgStore) volumeDeltaDir(volID VolumeID) string {
	if s.blockDataDir == "" {
		return ""
	}
	return filepath.Join(s.blockDataDir, "branch-deltas", string(volID))
}

func (s *pgStore) removeBranchDeltaDir(volID VolumeID, branch string) {
	if dir := s.branchDeltaDir(volID, branch); dir != "" {
		_ = os.RemoveAll(dir)
	}
}

func (s *pgStore) removeVolumeDeltaDir(volID VolumeID) {
	if dir := s.volumeDeltaDir(volID); dir != "" {
		_ = os.RemoveAll(dir)
	}
}

func (s *pgStore) cleanupLayerNowOrReclaim(layerID layer.LayerID) {
	if layerID == "" {
		return
	}
	if err := s.layers.Delete(context.Background(), layerID); err != nil && !errors.Is(err, layer.ErrNotFound) {
		s.enqueueStandaloneReclaim(layerID)
	}
}

func (s *pgStore) withReadTx(ctx context.Context, fn func(q *sqlcgen.Queries) error) error {
	tx, err := s.db.BeginTx(ctx, pgx.TxOptions{
		IsoLevel:   pgx.RepeatableRead,
		AccessMode: pgx.ReadOnly,
	})
	if err != nil {
		return err
	}
	defer func() {
		_ = tx.Rollback(context.Background())
	}()
	return fn(sqlcgen.New(tx))
}

func (s *pgStore) withWriteTx(ctx context.Context, fn func(tx pgx.Tx, q *sqlcgen.Queries) error) error {
	tx, err := s.db.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() {
		_ = tx.Rollback(context.Background())
	}()
	if err := fn(tx, sqlcgen.New(tx)); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func validateQuota(q Quota) error {
	if q.MaxBytes < 0 {
		return fmt.Errorf("%w: MaxBytes must not be negative", ErrInvalidInput)
	}
	if q.MaxFiles < 0 {
		return fmt.Errorf("%w: MaxFiles must not be negative", ErrInvalidInput)
	}
	return nil
}

func validateRefInput(ref string) error {
	if len(ref) == 0 {
		return fmt.Errorf("%w: ref must not be empty", ErrInvalidInput)
	}
	if !utf8.ValidString(ref) {
		return fmt.Errorf("%w: ref is not valid UTF-8", ErrInvalidInput)
	}
	if strings.IndexByte(ref, 0) >= 0 {
		return fmt.Errorf("%w: ref must not contain NUL byte", ErrInvalidInput)
	}
	return nil
}

func validateNonEmptyText(label, raw string) error {
	if len(raw) == 0 {
		return fmt.Errorf("%w: %s must not be empty", ErrInvalidInput, label)
	}
	if !utf8.ValidString(raw) {
		return fmt.Errorf("%w: %s is not valid UTF-8", ErrInvalidInput, label)
	}
	if strings.IndexByte(raw, 0) >= 0 {
		return fmt.Errorf("%w: %s must not contain NUL byte", ErrInvalidInput, label)
	}
	return nil
}

func isUniqueViolation(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "23505"
}

func mapLayerErr(err error) error {
	if err == nil {
		return nil
	}
	switch {
	case errors.Is(err, layer.ErrNotFound):
		return fmt.Errorf("%w: %w", ErrNotFound, err)
	case errors.Is(err, layer.ErrAlreadyExists):
		return fmt.Errorf("%w: %w", ErrAlreadyExists, err)
	case errors.Is(err, layer.ErrInvalidInput):
		return fmt.Errorf("%w: %w", ErrInvalidInput, err)
	default:
		return err
	}
}

func volumeRowToVolume(row sqlcgen.VolumeVolume) Volume {
	return Volume{
		ID:            VolumeID(row.ID),
		Name:          row.Name,
		Kind:          VolumeKind(row.Kind),
		ImageRef:      row.ImageRef,
		DefaultBranch: row.DefaultBranch,
		Quota: Quota{
			MaxBytes: row.MaxBytes,
			MaxFiles: row.MaxFiles,
		},
		CreatedAt: time.Unix(0, row.CreatedAtNs).UTC(),
		UpdatedAt: time.Unix(0, row.UpdatedAtNs).UTC(),
	}
}

func commitRowToCommit(row sqlcgen.VolumeCommit) Commit {
	parents := make([]CommitID, len(row.ParentIds))
	for i, p := range row.ParentIds {
		parents[i] = CommitID(p)
	}
	return Commit{
		ID:            CommitID(row.ID),
		VolumeID:      VolumeID(row.VolumeID),
		LayerID:       layer.LayerID(row.LayerID),
		ParentIDs:     parents,
		MergedSubpath: row.MergedSubpath,
		Message:       row.Message,
		Author:        row.Author,
		Usage: Usage{
			Bytes: row.SnapshotBytes,
			Files: row.SnapshotFiles,
		},
		Status:      CommitStatus(row.Status),
		CacheTaskID: row.CacheTaskID,
		StatusError: row.StatusError,
		CreatedAt:   time.Unix(0, row.CreatedAtNs).UTC(),
	}
}

func branchRowToBranch(row sqlcgen.VolumeBranch) Branch {
	return Branch{
		VolumeID:     VolumeID(row.VolumeID),
		Name:         row.Name,
		CommitID:     CommitID(row.CommitID),
		UpperLayerID: layer.LayerID(row.UpperLayerID),
		UpperUsage: Usage{
			Bytes: row.UpperBytes,
			Files: row.UpperFiles,
		},
		UpperDirty: row.UpperDirty,
		CreatedAt:  time.Unix(0, row.CreatedAtNs).UTC(),
		UpdatedAt:  time.Unix(0, row.UpdatedAtNs).UTC(),
	}
}

func tagRowToTag(row sqlcgen.VolumeTag) Tag {
	return Tag{
		VolumeID:  VolumeID(row.VolumeID),
		Name:      row.Name,
		CommitID:  CommitID(row.CommitID),
		Message:   row.Message,
		CreatedAt: time.Unix(0, row.CreatedAtNs).UTC(),
	}
}

func mountRowToMount(row sqlcgen.VolumeMount, commitID CommitID, layerID, upperLayerID layer.LayerID, upperDirty bool, rootIno layer.Ino) Mount {
	return Mount{
		ID:           MountID(row.ID),
		VolumeID:     VolumeID(row.VolumeID),
		Branch:       row.Branch,
		CommitID:     commitID,
		LayerID:      layerID,
		UpperLayerID: upperLayerID,
		UpperDirty:   upperDirty,
		Mode:         MountMode(row.Mode),
		HolderKind:   MountHolderKind(row.HolderKind),
		HolderID:     row.HolderID,
		Subpath:      row.Subpath,
		RootIno:      rootIno,
		CreatedAt:    time.Unix(0, row.CreatedAtNs).UTC(),
		HeartbeatAt:  time.Unix(0, row.HeartbeatAtNs).UTC(),
		ExpiresAt:    time.Unix(0, row.ExpiresAtNs).UTC(),
	}
}

func resolveRefTx(ctx context.Context, q *sqlcgen.Queries, volID VolumeID, ref string) (sqlcgen.VolumeCommit, error) {
	if err := validateRefInput(ref); err != nil {
		return sqlcgen.VolumeCommit{}, err
	}

	if b, err := q.GetBranch(ctx, sqlcgen.GetBranchParams{
		VolumeID: string(volID),
		Name:     ref,
	}); err == nil {
		c, err := q.GetCommit(ctx, sqlcgen.GetCommitParams{
			VolumeID: string(volID),
			ID:       b.CommitID,
		})
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return sqlcgen.VolumeCommit{}, ErrNotFound
			}
			return sqlcgen.VolumeCommit{}, err
		}
		return c, nil
	} else if !errors.Is(err, pgx.ErrNoRows) {
		return sqlcgen.VolumeCommit{}, err
	}

	if t, err := q.GetTag(ctx, sqlcgen.GetTagParams{
		VolumeID: string(volID),
		Name:     ref,
	}); err == nil {
		c, err := q.GetCommit(ctx, sqlcgen.GetCommitParams{
			VolumeID: string(volID),
			ID:       t.CommitID,
		})
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return sqlcgen.VolumeCommit{}, ErrNotFound
			}
			return sqlcgen.VolumeCommit{}, err
		}
		return c, nil
	} else if !errors.Is(err, pgx.ErrNoRows) {
		return sqlcgen.VolumeCommit{}, err
	}

	c, err := q.GetCommit(ctx, sqlcgen.GetCommitParams{
		VolumeID: string(volID),
		ID:       ref,
	})
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return sqlcgen.VolumeCommit{}, ErrNotFound
		}
		return sqlcgen.VolumeCommit{}, err
	}
	return c, nil
}

func resolveReadableLayerTx(ctx context.Context, q *sqlcgen.Queries, volID VolumeID, ref string) (layer.LayerID, error) {
	if err := validateRefInput(ref); err != nil {
		return "", err
	}

	if b, err := q.GetBranch(ctx, sqlcgen.GetBranchParams{
		VolumeID: string(volID),
		Name:     ref,
	}); err == nil {
		if b.UpperLayerID != "" {
			return layer.LayerID(b.UpperLayerID), nil
		}
		c, err := q.GetCommit(ctx, sqlcgen.GetCommitParams{
			VolumeID: string(volID),
			ID:       b.CommitID,
		})
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return "", ErrNotFound
			}
			return "", err
		}
		return layer.LayerID(c.LayerID), nil
	} else if !errors.Is(err, pgx.ErrNoRows) {
		return "", err
	}

	if t, err := q.GetTag(ctx, sqlcgen.GetTagParams{
		VolumeID: string(volID),
		Name:     ref,
	}); err == nil {
		c, err := q.GetCommit(ctx, sqlcgen.GetCommitParams{
			VolumeID: string(volID),
			ID:       t.CommitID,
		})
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return "", ErrNotFound
			}
			return "", err
		}
		return layer.LayerID(c.LayerID), nil
	} else if !errors.Is(err, pgx.ErrNoRows) {
		return "", err
	}

	c, err := q.GetCommit(ctx, sqlcgen.GetCommitParams{
		VolumeID: string(volID),
		ID:       ref,
	})
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return "", ErrNotFound
		}
		return "", err
	}
	return layer.LayerID(c.LayerID), nil
}

func (s *pgStore) resolveReadableLayer(ctx context.Context, volID VolumeID, ref string) (layer.LayerID, error) {
	var layerID layer.LayerID
	err := s.withReadTx(ctx, func(q *sqlcgen.Queries) error {
		var err error
		layerID, err = resolveReadableLayerTx(ctx, q, volID, ref)
		return err
	})
	return layerID, err
}
