package objectstore

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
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

type ReadRequest struct {
	Key    ObjectKey
	Offset int64
	Dst    []byte
}

type ReadResult struct {
	N   int
	Err error
}

type Options struct {
	DataDir       string
	MaxObjectSize int64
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
	ReadBatch(ctx context.Context, reqs []ReadRequest) ([]ReadResult, error)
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
	opts Options
}

func New(ctx context.Context, opts Options) (Store, error) {
	if ctx == nil {
		return nil, ErrNilContext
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

	return &localStore{opts: norm}, nil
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

	path, err := s.objectPath(key)
	if err != nil {
		return ObjectMeta{}, err
	}
	fi, err := os.Stat(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return ObjectMeta{}, ErrNotFound
		}
		return ObjectMeta{}, err
	}
	if !fi.Mode().IsRegular() {
		return ObjectMeta{}, fmt.Errorf("%w: object %s is not a regular file", ErrIntegrityMismatch, key)
	}
	return ObjectMeta{
		Key:  key,
		Size: fi.Size(),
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
	defer func() { _ = f.Close() }()

	if len(dst) == 0 {
		return 0, nil
	}
	return f.ReadAt(dst, off)
}

func (s *localStore) ReadBatch(ctx context.Context, reqs []ReadRequest) ([]ReadResult, error) {
	if ctx == nil {
		return nil, ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if len(reqs) == 0 {
		return nil, nil
	}

	results := make([]ReadResult, len(reqs))
	groups := make(map[ObjectKey][]int, len(reqs))
	keyOrder := make([]ObjectKey, 0, len(reqs))

	for i, req := range reqs {
		if err := ValidateKey(req.Key); err != nil {
			results[i].Err = err
			continue
		}
		if req.Offset < 0 {
			results[i].Err = fmt.Errorf("%w: negative offset %d", ErrOutOfRange, req.Offset)
			continue
		}
		if _, exists := groups[req.Key]; !exists {
			keyOrder = append(keyOrder, req.Key)
		}
		groups[req.Key] = append(groups[req.Key], i)
	}

	for _, key := range keyOrder {
		if err := ctx.Err(); err != nil {
			return results, err
		}
		idxs := groups[key]
		path, err := s.objectPath(key)
		if err != nil {
			for _, idx := range idxs {
				results[idx].Err = err
			}
			continue
		}

		f, err := os.Open(path)
		if err != nil {
			openErr := err
			if errors.Is(err, os.ErrNotExist) {
				openErr = fmt.Errorf("%w: %w", ErrNotFound, err)
			}
			for _, idx := range idxs {
				results[idx].Err = openErr
			}
			continue
		}

		if len(idxs) > 1 {
			slices.SortFunc(idxs, func(a, b int) int {
				if c := cmp.Compare(reqs[a].Offset, reqs[b].Offset); c != 0 {
					return c
				}
				return cmp.Compare(a, b)
			})
		}

		for _, idx := range idxs {
			if err := ctx.Err(); err != nil {
				_ = f.Close()
				return results, err
			}
			dst := reqs[idx].Dst
			if len(dst) == 0 {
				continue
			}
			n, readErr := f.ReadAt(dst, reqs[idx].Offset)
			results[idx] = ReadResult{N: n, Err: readErr}
		}
		_ = f.Close()
	}

	return results, nil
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
	if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return nil
}
