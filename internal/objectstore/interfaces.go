package objectstore

import (
	"context"
	"io"
)

type PutOption func(*putOptions)

type Store interface {
	Put(ctx context.Context, payload io.Reader, opts ...PutOption) ([]Extent, error)
	Stat(ctx context.Context, key ObjectKey) (ObjectMeta, error)
	ReadAt(ctx context.Context, key ObjectKey, dst []byte, off int64) (int, error)
	Delete(ctx context.Context, key ObjectKey) error
	io.Closer
}
