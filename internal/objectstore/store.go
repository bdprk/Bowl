package objectstore

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/starsrc/bowl/internal/objectstore/metadata"
	"github.com/starsrc/bowl/internal/objectstore/metadata/sqlcgen"
)

const (
	DefaultMaxObjectSize int64 = 64 << 20
	MinObjectSize        int64 = 64 << 10
)

type ObjectKey string

type Extent struct {
	Key    ObjectKey
	Offset int64
	Length int64
}

type ObjectMeta struct {
	Key  ObjectKey
	Size int64
}

type Options struct {
	DB            *pgxpool.Pool
	DataDir       string
	MaxObjectSize int64
	SkipMigrate   bool
}

func (o Options) Normalize() (Options, error) {
	if strings.TrimSpace(o.DataDir) == "" {
		return Options{}, fmt.Errorf("%w: DataDir must not be empty", ErrInvalidInput)
	}
	o.DataDir = filepath.Clean(o.DataDir)

	if o.MaxObjectSize == 0 {
		o.MaxObjectSize = DefaultMaxObjectSize
	} else if o.MaxObjectSize < MinObjectSize {
		return Options{}, fmt.Errorf(
			"%w: MaxObjectSize %d must be at least %d",
			ErrInvalidInput,
			o.MaxObjectSize,
			MinObjectSize,
		)
	}
	return o, nil
}

type Store interface {
	Put(ctx context.Context, payload io.Reader) ([]Extent, error)
	Stat(ctx context.Context, key ObjectKey) (ObjectMeta, error)
	ReadAt(ctx context.Context, key ObjectKey, dst []byte, off int64) (int, error)
	Delete(ctx context.Context, key ObjectKey) error
}

var (
	ErrNilContext        = errors.New("objectstore: nil context")
	ErrNotFound          = errors.New("objectstore: object not found")
	ErrInvalidInput      = errors.New("objectstore: invalid input")
	ErrOutOfRange        = errors.New("objectstore: offset out of range")
	ErrIntegrityMismatch = errors.New("objectstore: integrity mismatch")
)

var _ Store = (*localStore)(nil)

type localStore struct {
	opts    Options
	queries *sqlcgen.Queries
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
	norm, err := opts.Normalize()
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	if err := os.MkdirAll(filepath.Join(norm.DataDir, "objects"), 0o755); err != nil {
		return nil, fmt.Errorf("objectstore: create objects dir: %w", err)
	}

	if !norm.SkipMigrate {
		if err := Migrate(ctx, norm.DB); err != nil {
			return nil, err
		}
	}

	return &localStore{
		opts:    norm,
		queries: sqlcgen.New(norm.DB),
	}, nil
}

func (s *localStore) objectPath(key ObjectKey) (string, error) {
	rel, err := LocalObjectRelPath(key)
	if err != nil {
		return "", err
	}
	return filepath.Join(s.opts.DataDir, rel), nil
}

func (s *localStore) Stat(ctx context.Context, key ObjectKey) (ObjectMeta, error) {
	if ctx == nil {
		return ObjectMeta{}, ErrNilContext
	}
	if err := ValidateKey(key); err != nil {
		return ObjectMeta{}, err
	}
	if err := ctx.Err(); err != nil {
		return ObjectMeta{}, err
	}

	row, err := s.queries.GetObject(ctx, string(key))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return ObjectMeta{}, ErrNotFound
		}
		return ObjectMeta{}, err
	}
	return ObjectMeta{
		Key:  ObjectKey(row.Key),
		Size: row.Size,
	}, nil
}

func (s *localStore) ReadAt(ctx context.Context, key ObjectKey, dst []byte, off int64) (int, error) {
	if ctx == nil {
		return 0, ErrNilContext
	}
	if err := ValidateKey(key); err != nil {
		return 0, err
	}
	if off < 0 {
		return 0, fmt.Errorf("%w: negative offset %d", ErrOutOfRange, off)
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}

	row, err := s.queries.GetObject(ctx, string(key))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return 0, ErrNotFound
		}
		return 0, err
	}
	if len(dst) == 0 {
		return 0, nil
	}
	if off >= row.Size {
		return 0, io.EOF
	}

	avail := row.Size - off
	want := int64(len(dst))
	hitEOF := false
	if want > avail {
		want = avail
		hitEOF = true
	}

	path, err := s.objectPath(key)
	if err != nil {
		return 0, err
	}
	f, err := os.Open(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return 0, fmt.Errorf("%w: %w", ErrNotFound, err)
		}
		return 0, err
	}
	defer f.Close()

	n, err := f.ReadAt(dst[:want], off)
	if errors.Is(err, io.EOF) && int64(n) == want {
		err = nil
	}
	if err != nil {
		return n, err
	}
	if hitEOF {
		return n, io.EOF
	}
	return n, nil
}

func (s *localStore) Delete(ctx context.Context, key ObjectKey) error {
	if ctx == nil {
		return ErrNilContext
	}
	if err := ValidateKey(key); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	path, err := s.objectPath(key)
	if err != nil {
		return err
	}
	if err := s.queries.DeleteObject(ctx, string(key)); err != nil {
		return err
	}
	if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return nil
}
