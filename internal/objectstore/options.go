package objectstore

import (
	"fmt"
	"path/filepath"
	"strings"

	"github.com/starsrc/bowl/internal/objectstore/backend"
)

const (
	DefaultChunkSize                = 4 << 20
	MinChunkSize                    = 64 << 10
	MaxChunkSize                    = 64 << 20
	DefaultMaxObjectSize      int64 = 64 << 20
	DefaultMaxReadConcurrency       = 8
	DefaultMaxOpenFiles             = 128
)

type Options struct {
	DataDir            string
	Backend            backend.Backend
	ChunkSize          int64
	MaxObjectSize      int64
	MaxReadConcurrency int
	MaxOpenFiles       int
	SyncOnWrite        *bool
}

func BoolPtr(v bool) *bool {
	return &v
}

func (o Options) Normalize() (Options, error) {
	if strings.TrimSpace(o.DataDir) == "" {
		return Options{}, fmt.Errorf("%w: DataDir must not be empty", ErrInvalidInput)
	}
	o.DataDir = filepath.Clean(o.DataDir)

	if o.ChunkSize == 0 {
		o.ChunkSize = DefaultChunkSize
	} else if o.ChunkSize < MinChunkSize || o.ChunkSize > MaxChunkSize {
		return Options{}, fmt.Errorf(
			"%w: ChunkSize %d must be in [%d, %d]",
			ErrInvalidInput,
			o.ChunkSize,
			MinChunkSize,
			MaxChunkSize,
		)
	}

	if o.MaxObjectSize == 0 {
		o.MaxObjectSize = DefaultMaxObjectSize
	} else if o.MaxObjectSize < 0 {
		return Options{}, fmt.Errorf(
			"%w: MaxObjectSize %d must be non-negative",
			ErrInvalidInput,
			o.MaxObjectSize,
		)
	}

	if o.MaxReadConcurrency == 0 {
		o.MaxReadConcurrency = DefaultMaxReadConcurrency
	} else if o.MaxReadConcurrency < 0 {
		return Options{}, fmt.Errorf(
			"%w: MaxReadConcurrency %d must be non-negative",
			ErrInvalidInput,
			o.MaxReadConcurrency,
		)
	}

	if o.MaxOpenFiles == 0 {
		o.MaxOpenFiles = DefaultMaxOpenFiles
	} else if o.MaxOpenFiles < 0 {
		return Options{}, fmt.Errorf(
			"%w: MaxOpenFiles %d must be non-negative",
			ErrInvalidInput,
			o.MaxOpenFiles,
		)
	}

	if o.SyncOnWrite == nil {
		o.SyncOnWrite = BoolPtr(true)
	} else {
		o.SyncOnWrite = BoolPtr(*o.SyncOnWrite)
	}

	return o, nil
}
