package objectstore

import (
	"context"
	"io"
)

type ObjectWriter interface {
	Put(ctx context.Context, payload io.Reader) (ObjectKey, error)
}

type ObjectReader interface {
	Stat(ctx context.Context, key ObjectKey) (ObjectMeta, error)
	ReadAt(ctx context.Context, key ObjectKey, dst []byte, off int64) (int, error)
}

type ObjectDeleter interface {
	Delete(ctx context.Context, key ObjectKey) error
}

type Store interface {
	ObjectWriter
	ObjectReader
	ObjectDeleter
	Close() error
}

type RemoteBackend interface {
	Head(ctx context.Context, key string) (RemoteMeta, error)
	GetRange(ctx context.Context, key string, offset, length int64) (io.ReadCloser, error)
	Put(ctx context.Context, key string, r io.Reader, size int64, meta map[string]string) error
	Delete(ctx context.Context, key string) error
}
