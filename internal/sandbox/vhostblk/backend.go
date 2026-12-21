package vhostblk

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"time"
)

const (
	DefaultBlockSize    uint32 = 512
	DefaultNumQueues    uint32 = 1
	DefaultMaxQueueSize uint16 = 256
	MaxMemSlots         uint64 = 32
	MaxBlockIDBytes            = 20
)

var (
	ErrInvalidArgument = errors.New("vhostblk: invalid argument")
	ErrClosed          = errors.New("vhostblk: server closed")
	ErrUnsupported     = errors.New("vhostblk: unsupported operation")
	ErrReadOnly        = errors.New("vhostblk: backend is read-only")
	ErrOutOfRange      = errors.New("vhostblk: offset out of range")
	ErrProtocol        = errors.New("vhostblk: protocol error")
	ErrInvalidMemory   = errors.New("vhostblk: invalid guest memory address")
)

type BlockBackend interface {
	ReadAt(p []byte, off int64) (int, error)
	WriteAt(p []byte, off int64) (int, error)
	Flush() error
	Discard(off, length int64) error
	Size() int64
	BlockSize() uint32
	ReadOnly() bool
	ID() string
}

type Driver interface {
	Serve(ctx context.Context, socketPath string, backend BlockBackend) (Server, error)
}

type Server interface {
	SocketPath() string
	Close() error
}

type driverConfig struct {
	numQueues          uint32
	maxQueueSize       uint16
	iopsPerSec         int64
	bytesPerSec        int64
	socketMode         os.FileMode
	socketGID          int
	logger             *slog.Logger
	slowBlockThreshold time.Duration
}

type Option func(*driverConfig)

func WithNumQueues(n uint32) Option {
	return func(cfg *driverConfig) {
		if n > 0 {
			cfg.numQueues = n
		}
	}
}

func WithMaxQueueSize(n uint16) Option {
	return func(cfg *driverConfig) {
		if n > 0 && n&(n-1) == 0 {
			cfg.maxQueueSize = n
		}
	}
}

func WithRateLimit(iopsPerSec, bytesPerSec int64) Option {
	return func(cfg *driverConfig) {
		if iopsPerSec >= 0 {
			cfg.iopsPerSec = iopsPerSec
		}
		if bytesPerSec >= 0 {
			cfg.bytesPerSec = bytesPerSec
		}
	}
}

func WithSocketMode(mode os.FileMode) Option {
	return func(cfg *driverConfig) {
		if mode.Perm() != 0 {
			cfg.socketMode = mode.Perm()
		}
	}
}

func WithSocketGID(gid int) Option {
	return func(cfg *driverConfig) {
		if gid >= 0 {
			cfg.socketGID = gid
		}
	}
}

func WithLogger(logger *slog.Logger) Option {
	return func(cfg *driverConfig) {
		if logger != nil {
			cfg.logger = logger
		}
	}
}

func WithSlowBlockThreshold(d time.Duration) Option {
	return func(cfg *driverConfig) {
		if d >= 0 {
			cfg.slowBlockThreshold = d
		}
	}
}

func NewDriver(opts ...Option) Driver {
	cfg := driverConfig{
		numQueues:    DefaultNumQueues,
		maxQueueSize: DefaultMaxQueueSize,
		socketMode:   0o600,
		socketGID:    -1,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	if cfg.logger == nil {
		cfg.logger = slog.New(slog.DiscardHandler)
	}
	return &udsDriver{
		cfg:   cfg,
		ioSem: make(chan struct{}, maxGlobalIOWorkers),
	}
}

func NewMockDriver() Driver {
	return &mockDriver{}
}
