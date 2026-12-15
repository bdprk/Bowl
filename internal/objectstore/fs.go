package objectstore

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"time"
)

var (
	_ fs.FS         = (*fsAdapter)(nil)
	_ fs.StatFS     = (*fsAdapter)(nil)
	_ fs.ReadFileFS = (*fsAdapter)(nil)
	_ fs.File       = (*fsFile)(nil)
	_ io.ReaderAt   = (*fsFile)(nil)
	_ io.Seeker     = (*fsFile)(nil)
	_ fs.FileInfo   = objectFileInfo{}
)

func Stat(ctx context.Context, fsys FS, key ObjectKey) (ObjectMeta, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if fsys == nil {
		return ObjectMeta{}, fmt.Errorf("%w: filesystem must not be nil", ErrInvalidInput)
	}
	if sfs, ok := fsys.(StatFS); ok {
		return sfs.Stat(ctx, key)
	}
	obj, err := fsys.Open(ctx, key)
	if err != nil {
		return ObjectMeta{}, err
	}
	if obj == nil {
		return ObjectMeta{}, fmt.Errorf("%w: open returned nil object", ErrInvalidInput)
	}
	meta, statErr := obj.Stat()
	closeErr := obj.Close()
	if statErr != nil {
		return ObjectMeta{}, statErr
	}
	if closeErr != nil {
		return ObjectMeta{}, closeErr
	}
	return meta, nil
}

func ReadAt(ctx context.Context, fsys FS, key ObjectKey, dst []byte, off int64) (int, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if fsys == nil {
		return 0, fmt.Errorf("%w: filesystem must not be nil", ErrInvalidInput)
	}
	if rfs, ok := fsys.(ReadAtFS); ok {
		return rfs.ReadAt(ctx, key, dst, off)
	}
	obj, err := fsys.Open(ctx, key)
	if err != nil {
		return 0, err
	}
	if obj == nil {
		return 0, fmt.Errorf("%w: open returned nil object", ErrInvalidInput)
	}
	n, readErr := obj.ReadAt(dst, off)
	closeErr := obj.Close()
	if readErr != nil {
		return n, readErr
	}
	if closeErr != nil {
		return n, closeErr
	}
	return n, nil
}

func ReadAll(ctx context.Context, fsys FS, key ObjectKey) ([]byte, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if fsys == nil {
		return nil, fmt.Errorf("%w: filesystem must not be nil", ErrInvalidInput)
	}
	if sfs, ok := fsys.(StatFS); ok {
		if rfs, ok := fsys.(ReadAtFS); ok {
			meta, err := sfs.Stat(ctx, key)
			if err != nil {
				return nil, err
			}
			if meta.Size < 0 {
				return nil, fmt.Errorf("%w: negative object size %d", ErrIntegrityMismatch, meta.Size)
			}
			if meta.Size == 0 {
				return []byte{}, nil
			}
			sizeInt := int(meta.Size)
			if int64(sizeInt) != meta.Size {
				return nil, fmt.Errorf("%w: object size %d exceeds addressable memory", ErrOutOfRange, meta.Size)
			}
			buf := make([]byte, sizeInt)
			total := 0
			for total < len(buf) {
				n, err := rfs.ReadAt(ctx, key, buf[total:], int64(total))
				total += n
				if err != nil {
					if errors.Is(err, io.EOF) && total == len(buf) {
						return buf, nil
					}
					if errors.Is(err, io.EOF) {
						return nil, io.ErrUnexpectedEOF
					}
					return nil, err
				}
				if n == 0 {
					return nil, io.ErrUnexpectedEOF
				}
			}
			return buf, nil
		}
	}

	obj, err := fsys.Open(ctx, key)
	if err != nil {
		return nil, err
	}
	if obj == nil {
		return nil, fmt.Errorf("%w: open returned nil object", ErrInvalidInput)
	}
	data, readErr := io.ReadAll(obj)
	closeErr := obj.Close()
	if readErr != nil {
		return nil, readErr
	}
	if closeErr != nil {
		return nil, closeErr
	}
	return data, nil
}

func AsFS(ctx context.Context, fsys FS) fs.FS {
	if ctx == nil {
		ctx = context.Background()
	}
	return &fsAdapter{
		ctx:  ctx,
		fsys: fsys,
	}
}

type fsAdapter struct {
	ctx  context.Context
	fsys FS
}

func (a *fsAdapter) Open(name string) (fs.File, error) {
	key, err := validateFSName("open", name)
	if err != nil {
		return nil, err
	}
	if a.fsys == nil {
		return nil, wrapPathError("open", name, fmt.Errorf("%w: filesystem must not be nil", ErrInvalidInput))
	}
	obj, err := a.fsys.Open(a.ctx, key)
	if err != nil {
		return nil, wrapPathError("open", name, err)
	}
	if obj == nil {
		return nil, wrapPathError("open", name, fmt.Errorf("%w: open returned nil object", ErrInvalidInput))
	}
	return &fsFile{
		name: name,
		obj:  obj,
	}, nil
}

func (a *fsAdapter) Stat(name string) (fs.FileInfo, error) {
	key, err := validateFSName("stat", name)
	if err != nil {
		return nil, err
	}
	meta, err := Stat(a.ctx, a.fsys, key)
	if err != nil {
		return nil, wrapPathError("stat", name, err)
	}
	return objectFileInfo{meta: meta}, nil
}

func (a *fsAdapter) ReadFile(name string) ([]byte, error) {
	key, err := validateFSName("read", name)
	if err != nil {
		return nil, err
	}
	data, err := ReadAll(a.ctx, a.fsys, key)
	if err != nil {
		return nil, wrapPathError("read", name, err)
	}
	return data, nil
}

type fsFile struct {
	name string
	obj  Object
}

func (f *fsFile) Stat() (fs.FileInfo, error) {
	meta, err := f.obj.Stat()
	if err != nil {
		return nil, wrapPathError("stat", f.name, err)
	}
	return objectFileInfo{meta: meta}, nil
}

func (f *fsFile) Read(p []byte) (int, error) {
	n, err := f.obj.Read(p)
	if err == nil || err == io.EOF {
		return n, err
	}
	return n, wrapPathError("read", f.name, err)
}

func (f *fsFile) ReadAt(p []byte, off int64) (int, error) {
	n, err := f.obj.ReadAt(p, off)
	if err == nil || err == io.EOF {
		return n, err
	}
	return n, wrapPathError("readat", f.name, err)
}

func (f *fsFile) Seek(offset int64, whence int) (int64, error) {
	pos, err := f.obj.Seek(offset, whence)
	if err != nil {
		return pos, wrapPathError("seek", f.name, err)
	}
	return pos, nil
}

func (f *fsFile) Close() error {
	if err := f.obj.Close(); err != nil {
		return wrapPathError("close", f.name, err)
	}
	return nil
}

type objectFileInfo struct {
	meta ObjectMeta
}

func (i objectFileInfo) Name() string       { return string(i.meta.Key) }
func (i objectFileInfo) Size() int64        { return i.meta.Size }
func (i objectFileInfo) Mode() fs.FileMode  { return fs.FileMode(0o444) }
func (i objectFileInfo) ModTime() time.Time { return time.Time{} }
func (i objectFileInfo) IsDir() bool        { return false }
func (i objectFileInfo) Sys() any           { return i.meta }

func validateFSName(op, name string) (ObjectKey, error) {
	if !fs.ValidPath(name) {
		err := ValidateKey(ObjectKey(name))
		if err == nil {
			err = fmt.Errorf("%w: invalid path %q", ErrInvalidInput, name)
		}
		return "", &fs.PathError{
			Op:   op,
			Path: name,
			Err:  fmt.Errorf("%w: %w", fs.ErrInvalid, err),
		}
	}
	key := ObjectKey(name)
	if err := ValidateKey(key); err != nil {
		return "", &fs.PathError{
			Op:   op,
			Path: name,
			Err:  fmt.Errorf("%w: %w", fs.ErrInvalid, err),
		}
	}
	return key, nil
}

func mapFSError(err error) error {
	switch {
	case errors.Is(err, ErrNotFound):
		return fmt.Errorf("%w: %w", fs.ErrNotExist, err)
	case errors.Is(err, ErrInvalidInput):
		return fmt.Errorf("%w: %w", fs.ErrInvalid, err)
	case errors.Is(err, ErrClosed):
		return fmt.Errorf("%w: %w", fs.ErrClosed, err)
	default:
		return err
	}
}

func wrapPathError(op, name string, err error) error {
	if err == nil {
		return nil
	}
	return &fs.PathError{
		Op:   op,
		Path: name,
		Err:  mapFSError(err),
	}
}
