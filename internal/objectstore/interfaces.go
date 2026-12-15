package objectstore

import (
	"context"
	"io"
)

type FS interface {
	Open(ctx context.Context, key ObjectKey) (Object, error)
}

type Object interface {
	Stat() (ObjectMeta, error)
	io.Reader
	io.ReaderAt
	io.Seeker
	io.Closer
}

type StatFS interface {
	FS
	Stat(ctx context.Context, key ObjectKey) (ObjectMeta, error)
}

type ReadAtFS interface {
	FS
	ReadAt(ctx context.Context, key ObjectKey, dst []byte, off int64) (int, error)
}

type WriteFS interface {
	Put(ctx context.Context, payload io.Reader) (ObjectKey, error)
}

type DeleteFS interface {
	Delete(ctx context.Context, key ObjectKey) error
}

type Store interface {
	FS
	StatFS
	ReadAtFS
	WriteFS
	DeleteFS
	io.Closer
}

type RemoteBackend interface {
	Head(ctx context.Context, key string) (RemoteMeta, error)
	GetRange(ctx context.Context, key string, offset, length int64) (io.ReadCloser, error)
	Put(ctx context.Context, key string, r io.Reader, size int64, meta map[string]string) error
	Delete(ctx context.Context, key string) error
}
