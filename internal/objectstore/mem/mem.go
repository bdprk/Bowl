package mem

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"sync"
	"sync/atomic"

	"github.com/starsrc/bowl/internal/objectstore"
)

var _ objectstore.RemoteBackend = (*Backend)(nil)

type Stats struct {
	HeadCalls     int64
	GetRangeCalls int64
	PutCalls      int64
	DeleteCalls   int64
	BytesRead     int64
}

type storedObject struct {
	data   []byte
	etag   string
	sha256 string
}

type Backend struct {
	OnHead     func(ctx context.Context, key string) error
	OnGetRange func(ctx context.Context, key string, offset, length int64) error
	OnPut      func(ctx context.Context, key string, size int64, meta map[string]string) error
	OnDelete   func(ctx context.Context, key string) error

	mu      sync.RWMutex
	objects map[string]storedObject

	headCalls     atomic.Int64
	getRangeCalls atomic.Int64
	putCalls      atomic.Int64
	deleteCalls   atomic.Int64
	bytesRead     atomic.Int64
}

func New() *Backend {
	return &Backend{
		objects: make(map[string]storedObject),
	}
}

func (b *Backend) Stats() Stats {
	return Stats{
		HeadCalls:     b.headCalls.Load(),
		GetRangeCalls: b.getRangeCalls.Load(),
		PutCalls:      b.putCalls.Load(),
		DeleteCalls:   b.deleteCalls.Load(),
		BytesRead:     b.bytesRead.Load(),
	}
}

func (b *Backend) ResetStats() {
	b.headCalls.Store(0)
	b.getRangeCalls.Store(0)
	b.putCalls.Store(0)
	b.deleteCalls.Store(0)
	b.bytesRead.Store(0)
}

func (b *Backend) Head(ctx context.Context, key string) (objectstore.RemoteMeta, error) {
	b.headCalls.Add(1)

	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return objectstore.RemoteMeta{}, err
		}
	}
	if key == "" {
		return objectstore.RemoteMeta{}, fmt.Errorf("%w: remote key must not be empty", objectstore.ErrInvalidInput)
	}
	if hook := b.OnHead; hook != nil {
		if err := hook(ctx, key); err != nil {
			return objectstore.RemoteMeta{}, err
		}
	}

	b.mu.RLock()
	obj, ok := b.objects[key]
	b.mu.RUnlock()
	if !ok {
		return objectstore.RemoteMeta{}, fmt.Errorf("%w: %s", objectstore.ErrNotFound, key)
	}

	return objectstore.RemoteMeta{
		Size:   int64(len(obj.data)),
		ETag:   obj.etag,
		SHA256: obj.sha256,
	}, nil
}

func (b *Backend) GetRange(ctx context.Context, key string, offset, length int64) (io.ReadCloser, error) {
	b.getRangeCalls.Add(1)

	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}
	if key == "" {
		return nil, fmt.Errorf("%w: remote key must not be empty", objectstore.ErrInvalidInput)
	}
	if offset < 0 || length <= 0 {
		return nil, fmt.Errorf(
			"%w: invalid range offset=%d length=%d",
			objectstore.ErrInvalidInput,
			offset,
			length,
		)
	}
	if hook := b.OnGetRange; hook != nil {
		if err := hook(ctx, key, offset, length); err != nil {
			return nil, err
		}
	}

	b.mu.RLock()
	obj, ok := b.objects[key]
	b.mu.RUnlock()
	if !ok {
		return nil, fmt.Errorf("%w: %s", objectstore.ErrNotFound, key)
	}

	size := int64(len(obj.data))
	if offset >= size {
		return nil, fmt.Errorf("%w: offset %d >= size %d", objectstore.ErrOutOfRange, offset, size)
	}

	avail := size - offset
	readLen := length
	if readLen > avail {
		readLen = avail
	}
	chunk := obj.data[offset : offset+readLen]

	return &rangeReadCloser{
		ctx:       ctx,
		r:         bytes.NewReader(chunk),
		bytesRead: &b.bytesRead,
	}, nil
}

func (b *Backend) Put(ctx context.Context, key string, r io.Reader, size int64, meta map[string]string) error {
	b.putCalls.Add(1)

	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	if key == "" {
		return fmt.Errorf("%w: remote key must not be empty", objectstore.ErrInvalidInput)
	}
	if r == nil {
		return fmt.Errorf("%w: payload reader must not be nil", objectstore.ErrInvalidInput)
	}
	if hook := b.OnPut; hook != nil {
		if err := hook(ctx, key, size, meta); err != nil {
			return err
		}
	}

	var (
		data []byte
		err  error
	)
	if size >= 0 {
		limit := size + 1
		if limit < size {
			limit = size
		}
		data, err = io.ReadAll(io.LimitReader(r, limit))
		if err != nil {
			return err
		}
		if int64(len(data)) != size {
			return fmt.Errorf(
				"%w: payload size mismatch for %q: expected %d bytes, read %d",
				objectstore.ErrInvalidInput,
				key,
				size,
				len(data),
			)
		}
	} else {
		data, err = io.ReadAll(r)
		if err != nil {
			return err
		}
	}

	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}

	sum := sha256.Sum256(data)
	etag := `"` + hex.EncodeToString(sum[:]) + `"`

	var sha256Meta string
	if meta != nil {
		sha256Meta = meta[objectstore.RemoteMetaSHA256Key]
	}

	b.mu.Lock()
	if b.objects == nil {
		b.objects = make(map[string]storedObject)
	}
	b.objects[key] = storedObject{
		data:   data,
		etag:   etag,
		sha256: sha256Meta,
	}
	b.mu.Unlock()

	return nil
}

func (b *Backend) Delete(ctx context.Context, key string) error {
	b.deleteCalls.Add(1)

	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	if key == "" {
		return fmt.Errorf("%w: remote key must not be empty", objectstore.ErrInvalidInput)
	}
	if hook := b.OnDelete; hook != nil {
		if err := hook(ctx, key); err != nil {
			return err
		}
	}

	b.mu.Lock()
	delete(b.objects, key)
	b.mu.Unlock()

	return nil
}

type rangeReadCloser struct {
	ctx       context.Context
	r         *bytes.Reader
	bytesRead *atomic.Int64

	mu     sync.Mutex
	closed bool
}

func (rc *rangeReadCloser) Read(p []byte) (int, error) {
	if rc.ctx != nil {
		if err := rc.ctx.Err(); err != nil {
			return 0, err
		}
	}

	rc.mu.Lock()
	defer rc.mu.Unlock()
	if rc.closed {
		return 0, errors.New("objectstore/mem: range reader closed")
	}

	n, err := rc.r.Read(p)
	if n > 0 {
		rc.bytesRead.Add(int64(n))
	}
	return n, err
}

func (rc *rangeReadCloser) Close() error {
	rc.mu.Lock()
	rc.closed = true
	rc.mu.Unlock()
	return nil
}
