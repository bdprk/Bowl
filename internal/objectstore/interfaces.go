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
	CreateAppendable(ctx context.Context) (ObjectKey, error)
	Append(ctx context.Context, key ObjectKey, data []byte) (int64, error)
	Seal(ctx context.Context, key ObjectKey) (ObjectMeta, error)
	Stat(ctx context.Context, key ObjectKey) (ObjectMeta, error)
	ReadAt(ctx context.Context, key ObjectKey, dst []byte, off int64) (int, error)
	Delete(ctx context.Context, key ObjectKey) error
	io.Closer
}
