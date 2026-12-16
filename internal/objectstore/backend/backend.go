package backend

import (
	"context"
	"errors"
	"io"
)

const MetaSHA256Key = "bowl-sha256"

type Meta struct {
	Size   int64
	ETag   string
	SHA256 string
}

var (
	ErrNotFound          = errors.New("backend: object not found")
	ErrInvalidInput      = errors.New("backend: invalid input")
	ErrOutOfRange        = errors.New("backend: range out of bounds")
	ErrUnavailable       = errors.New("backend: backend unavailable")
	ErrIntegrityMismatch = errors.New("backend: integrity mismatch")
)

type Backend interface {
	Head(ctx context.Context, key string) (Meta, error)
	GetRange(ctx context.Context, key string, offset, length int64) (io.ReadCloser, error)
	Put(ctx context.Context, key string, r io.Reader, size int64, meta map[string]string) error
	Delete(ctx context.Context, key string) error
}
