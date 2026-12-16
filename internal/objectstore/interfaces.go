package objectstore

import (
	"context"
	"io"
)

type Writer interface {
	io.Writer
	Commit() (ObjectKey, error)
	io.Closer
}

type Store interface {
	Put(ctx context.Context, payload io.Reader) (ObjectKey, error)
	Create(ctx context.Context) (Writer, error)
	Stat(ctx context.Context, key ObjectKey) (ObjectMeta, error)
	ReadAt(ctx context.Context, key ObjectKey, dst []byte, off int64) (int, error)
	Delete(ctx context.Context, key ObjectKey) error
	io.Closer
}
