package volume

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/starsrc/bowl/internal/layer"
	"github.com/starsrc/bowl/internal/volume/metadata"
	"github.com/starsrc/bowl/internal/volume/metadata/sqlcgen"
)

type Options struct {
	DB          *pgxpool.Pool
	Layers      layer.Store
	SkipMigrate bool
}

type Usage struct {
	Bytes int64
	Files int64
}

type Quota struct {
	MaxBytes int64
	MaxFiles int64
}

type Volume struct {
	ID            VolumeID
	Name          string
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
	CreatedAt     time.Time
}

type Branch struct {
	VolumeID  VolumeID
	Name      string
	CommitID  CommitID
	CreatedAt time.Time
	UpdatedAt time.Time
}

type Tag struct {
	VolumeID  VolumeID
	Name      string
	CommitID  CommitID
	Message   string
	CreatedAt time.Time
}

type CreateVolumeOptions struct {
	ID            VolumeID
	Name          string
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
	Message string
	Author  string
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
	Mode    uint32
	Message string
	Author  string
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

	CreateBranch(ctx context.Context, volID VolumeID, name, fromRef string) (Branch, error)
	GetBranch(ctx context.Context, volID VolumeID, name string) (Branch, error)
	ListBranches(ctx context.Context, volID VolumeID) ([]Branch, error)
	ResetBranch(ctx context.Context, volID VolumeID, name, targetRef string, opts ResetBranchOptions) (Branch, error)
	DeleteBranch(ctx context.Context, volID VolumeID, name string) error

	CreateTag(ctx context.Context, volID VolumeID, name, targetRef, message string) (Tag, error)
	GetTag(ctx context.Context, volID VolumeID, name string) (Tag, error)
	ListTags(ctx context.Context, volID VolumeID) ([]Tag, error)
	DeleteTag(ctx context.Context, volID VolumeID, name string) error

	OpenUpper(ctx context.Context, volID VolumeID, baseRef string) (*Upper, error)
	Commit(ctx context.Context, volID VolumeID, branch string, upper *Upper, opts CommitOptions) (Commit, error)

	Diff(ctx context.Context, volID VolumeID, baseRef, targetRef, subpath string) ([]layer.DiffEntry, error)
	Merge(ctx context.Context, volID VolumeID, targetBranch, sourceRef string, opts MergeOptions) (MergeResult, error)
	MergeSubpath(ctx context.Context, volID VolumeID, targetBranch, sourceRef, subpath string, opts MergeOptions) (MergeResult, error)

	StatPath(ctx context.Context, volID VolumeID, ref, path string) (layer.Attr, error)
	ReadDir(ctx context.Context, volID VolumeID, ref, path string) ([]layer.DirEntry, error)
	ReadFile(ctx context.Context, volID VolumeID, ref, path string) ([]byte, error)
	WriteFile(ctx context.Context, volID VolumeID, branch, path string, data []byte, opts WritePathOptions) (Commit, error)
	DeletePath(ctx context.Context, volID VolumeID, branch, path string, opts WritePathOptions) (Commit, error)
}

type pgStore struct {
	db        *pgxpool.Pool
	layers    layer.Store
	queries   *sqlcgen.Queries
	reclaimer *layerReclaimer
	now       func() time.Time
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
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !opts.SkipMigrate {
		if err := Migrate(ctx, opts.DB); err != nil {
			return nil, err
		}
	}
	return &pgStore{
		db:        opts.DB,
		layers:    opts.Layers,
		queries:   sqlcgen.New(opts.DB),
		reclaimer: newLayerReclaimer(opts.Layers),
		now:       time.Now,
	}, nil
}

func (s *pgStore) Close() error {
	if s.reclaimer != nil {
		s.reclaimer.Close()
	}
	return nil
}

func (s *pgStore) nowNS() int64 {
	return s.now().UTC().UnixNano()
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

func (s *pgStore) withWriteTx(ctx context.Context, fn func(q *sqlcgen.Queries) error) error {
	tx, err := s.db.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() {
		_ = tx.Rollback(context.Background())
	}()
	if err := fn(sqlcgen.New(tx)); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func (s *pgStore) enqueueLayerDeletes(layerIDs []string) {
	if len(layerIDs) == 0 || s.reclaimer == nil {
		return
	}
	ids := make([]layer.LayerID, 0, len(layerIDs))
	for _, raw := range layerIDs {
		if raw != "" {
			ids = append(ids, layer.LayerID(raw))
		}
	}
	s.reclaimer.Enqueue(ids...)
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
		CreatedAt: time.Unix(0, row.CreatedAtNs).UTC(),
	}
}

func branchRowToBranch(row sqlcgen.VolumeBranch) Branch {
	return Branch{
		VolumeID:  VolumeID(row.VolumeID),
		Name:      row.Name,
		CommitID:  CommitID(row.CommitID),
		CreatedAt: time.Unix(0, row.CreatedAtNs).UTC(),
		UpdatedAt: time.Unix(0, row.UpdatedAtNs).UTC(),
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
