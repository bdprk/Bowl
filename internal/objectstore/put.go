package objectstore

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"

	"github.com/starsrc/bowl/internal/objectstore/metadata/sqlcgen"
)

const (
	writeBufSize    = 32 << 10
	rollbackTimeout = 10 * time.Second
)

type ctxReader struct {
	ctx context.Context
	r   io.Reader
}

func (cr ctxReader) Read(p []byte) (int, error) {
	if err := cr.ctx.Err(); err != nil {
		return 0, err
	}
	n, err := cr.r.Read(p)
	if err == nil {
		if ctxErr := cr.ctx.Err(); ctxErr != nil {
			return n, ctxErr
		}
	}
	return n, err
}

func (s *localStore) Put(ctx context.Context, payload io.Reader) ([]Extent, error) {
	if ctx == nil {
		return nil, ErrNilContext
	}
	if payload == nil {
		return nil, fmt.Errorf("%w: payload must not be nil", ErrInvalidInput)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	br := bufio.NewReaderSize(ctxReader{ctx: ctx, r: payload}, writeBufSize)
	copyBuf := make([]byte, writeBufSize)
	var extents []Extent

	for {
		if err := ctx.Err(); err != nil {
			s.rollbackExtents(extents)
			return nil, err
		}

		_, err := br.Peek(1)
		if errors.Is(err, io.EOF) {
			return extents, nil
		}
		if err != nil {
			s.rollbackExtents(extents)
			return nil, err
		}

		ext, err := s.writeSingleObject(ctx, br, copyBuf)
		if err != nil {
			s.rollbackExtents(extents)
			return nil, err
		}
		extents = append(extents, ext)
	}
}

func (s *localStore) writeSingleObject(ctx context.Context, br *bufio.Reader, copyBuf []byte) (Extent, error) {
	if err := ctx.Err(); err != nil {
		return Extent{}, err
	}

	key, err := GenerateObjectKey()
	if err != nil {
		return Extent{}, err
	}
	finalPath, err := s.objectPath(key)
	if err != nil {
		return Extent{}, err
	}
	dir := filepath.Dir(finalPath)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return Extent{}, err
	}

	tmpFile, err := os.CreateTemp(dir, ".tmp-*")
	if err != nil {
		return Extent{}, err
	}
	tmpPath := tmpFile.Name()
	tmpClosed := false
	renamed := false
	defer func() {
		if !tmpClosed {
			_ = tmpFile.Close()
		}
		if !renamed {
			_ = os.Remove(tmpPath)
		}
	}()

	written, err := io.CopyBuffer(tmpFile, io.LimitReader(br, s.opts.MaxObjectSize), copyBuf)
	if err != nil {
		return Extent{}, err
	}
	if err := ctx.Err(); err != nil {
		return Extent{}, err
	}
	if written == 0 {
		return Extent{}, fmt.Errorf("%w: unexpected zero-byte object write", ErrIntegrityMismatch)
	}
	if err := tmpFile.Sync(); err != nil {
		return Extent{}, err
	}
	tmpClosed = true
	if err := tmpFile.Close(); err != nil {
		return Extent{}, err
	}
	if err := os.Rename(tmpPath, finalPath); err != nil {
		return Extent{}, err
	}
	renamed = true

	if err := s.queries.InsertObject(ctx, sqlcgen.InsertObjectParams{
		Key:       string(key),
		Size:      written,
		CreatedAt: time.Now().UnixNano(),
	}); err != nil {
		_ = os.Remove(finalPath)
		return Extent{}, err
	}

	return Extent{
		Key:    key,
		Offset: 0,
		Length: written,
	}, nil
}

func (s *localStore) rollbackExtents(extents []Extent) {
	if len(extents) == 0 {
		return
	}
	cleanupCtx, cancel := context.WithTimeout(context.Background(), rollbackTimeout)
	defer cancel()
	for _, ext := range extents {
		_ = s.queries.DeleteObject(cleanupCtx, string(ext.Key))
		if path, err := s.objectPath(ext.Key); err == nil {
			_ = os.Remove(path)
		}
	}
}
