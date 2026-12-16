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

type RemoteBackend interface {
	Head(ctx context.Context, key string) (RemoteMeta, error)
	GetRange(ctx context.Context, key string, offset, length int64) (io.ReadCloser, error)
	Put(ctx context.Context, key string, r io.Reader, size int64, meta map[string]string) error
	Delete(ctx context.Context, key string) error
}
