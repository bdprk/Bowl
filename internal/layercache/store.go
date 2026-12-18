package layercache

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/starsrc/bowl/internal/layer"
	"github.com/starsrc/bowl/internal/layercache/ext4meta"
	"github.com/starsrc/bowl/internal/layercache/metadata"
	"github.com/starsrc/bowl/internal/layercache/metadata/sqlcgen"
	"github.com/starsrc/bowl/internal/objectstore"
)

type Store interface {
	Build(ctx context.Context, req BuildRequest) (Entry, BuildStats, error)
	Get(ctx context.Context, layerID layer.LayerID) (Entry, error)
	LoadRawTree(ctx context.Context, layerID layer.LayerID) ([]layer.ExportedInode, error)
	LoadExt4Meta(ctx context.Context, layerID layer.LayerID) (*ext4meta.Bundle, error)
	Delete(ctx context.Context, layerID layer.LayerID) error
}

var _ Store = (*pgStore)(nil)

type buildLockEntry struct {
	mu   sync.Mutex
	refs int
}

type pgStore struct {
	db                  *pgxpool.Pool
	layers              layer.Store
	objects             objectstore.Store
	queries             *sqlcgen.Queries
	defaultExt4DiskSize int64
	now                 func() time.Time

	buildMu    sync.Mutex
	buildLocks map[layer.LayerID]*buildLockEntry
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
	norm, err := opts.Normalize()
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !norm.SkipMigrate {
		if err := Migrate(ctx, norm.DB); err != nil {
			return nil, err
		}
	}
	return &pgStore{
		db:                  norm.DB,
		layers:              norm.Layers,
		objects:             norm.Objects,
		queries:             sqlcgen.New(norm.DB),
		defaultExt4DiskSize: norm.DefaultExt4DiskSize,
		now:                 time.Now,
		buildLocks:          make(map[layer.LayerID]*buildLockEntry),
	}, nil
}

func (s *pgStore) nowNS() int64 {
	return s.now().UTC().UnixNano()
}

func (s *pgStore) acquireBuildLock(id layer.LayerID) func() {
	s.buildMu.Lock()
	entry, ok := s.buildLocks[id]
	if !ok {
		entry = &buildLockEntry{}
		s.buildLocks[id] = entry
	}
	entry.refs++
	s.buildMu.Unlock()

	entry.mu.Lock()
	return func() {
		entry.mu.Unlock()
		s.buildMu.Lock()
		entry.refs--
		if entry.refs == 0 {
			delete(s.buildLocks, id)
		}
		s.buildMu.Unlock()
	}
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

func (s *pgStore) Get(ctx context.Context, layerID layer.LayerID) (Entry, error) {
	if ctx == nil {
		return Entry{}, ErrNilContext
	}
	if err := layer.ValidateLayerID(layerID); err != nil {
		return Entry{}, fmt.Errorf("%w: %w", ErrInvalidInput, err)
	}
	if err := ctx.Err(); err != nil {
		return Entry{}, err
	}
	row, err := s.queries.GetEntry(ctx, string(layerID))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return Entry{}, ErrNotFound
		}
		return Entry{}, err
	}
	return entryFromRow(row)
}

func (s *pgStore) LoadRawTree(ctx context.Context, layerID layer.LayerID) ([]layer.ExportedInode, error) {
	entry, err := s.Get(ctx, layerID)
	if err != nil {
		return nil, err
	}
	return s.readRawTreeFromExtents(ctx, entry.RawMetaExtents)
}

func (s *pgStore) LoadExt4Meta(ctx context.Context, layerID layer.LayerID) (*ext4meta.Bundle, error) {
	entry, err := s.Get(ctx, layerID)
	if err != nil {
		return nil, err
	}
	return s.readExt4BundleFromExtents(ctx, entry.Ext4MetaExtents)
}

type errCaptureReader struct {
	r   io.Reader
	err error
}

func (e *errCaptureReader) Read(p []byte) (int, error) {
	n, err := e.r.Read(p)
	if err != nil && !errors.Is(err, io.EOF) && e.err == nil {
		e.err = err
	}
	return n, err
}

func (s *pgStore) readRawTreeFromExtents(ctx context.Context, extents []objectstore.Extent) ([]layer.ExportedInode, error) {
	er, err := objectstore.NewExtentReader(ctx, s.objects, extents)
	if err != nil {
		return nil, err
	}
	cr := &errCaptureReader{r: io.NewSectionReader(er, 0, er.Size())}
	inodes, err := ext4meta.DecodeRawTree(cr)
	if err != nil {
		if errors.Is(cr.err, objectstore.ErrNotFound) || errors.Is(err, objectstore.ErrNotFound) {
			return nil, objectstore.ErrNotFound
		}
		if errors.Is(err, ext4meta.ErrInvalidFormat) {
			return nil, fmt.Errorf("%w: %w", ErrIntegrityMismatch, err)
		}
		return nil, err
	}
	return inodes, nil
}

func (s *pgStore) readExt4BundleFromExtents(ctx context.Context, extents []objectstore.Extent) (*ext4meta.Bundle, error) {
	er, err := objectstore.NewExtentReader(ctx, s.objects, extents)
	if err != nil {
		return nil, err
	}
	cr := &errCaptureReader{r: io.NewSectionReader(er, 0, er.Size())}
	bundle, err := ext4meta.DecodeExt4Bundle(cr)
	if err != nil {
		if errors.Is(cr.err, objectstore.ErrNotFound) || errors.Is(err, objectstore.ErrNotFound) {
			return nil, objectstore.ErrNotFound
		}
		if errors.Is(err, ext4meta.ErrInvalidFormat) {
			return nil, fmt.Errorf("%w: %w", ErrIntegrityMismatch, err)
		}
		return nil, err
	}
	return bundle, nil
}
