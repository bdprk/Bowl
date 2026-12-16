package objectstore

import (
	"container/list"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"hash"
	"io"
	"os"
	"path/filepath"
	"sync"
)

const hashStreamBufSize = 32 << 10

type fdEntry struct {
	key     ObjectKey
	file    *os.File
	elem    *list.Element
	refs    int
	evicted bool
	closed  bool
}

type localDataStore struct {
	dataDir  string
	maxFiles int

	mu      sync.Mutex
	closed  bool
	entries map[ObjectKey]*fdEntry
	lru     *list.List
}

func newLocalDataStore(dataDir string, maxOpenFiles int) *localDataStore {
	if maxOpenFiles <= 0 {
		maxOpenFiles = DefaultMaxOpenFiles
	}
	return &localDataStore{
		dataDir:  dataDir,
		maxFiles: maxOpenFiles,
		entries:  make(map[ObjectKey]*fdEntry),
		lru:      list.New(),
	}
}

func (l *localDataStore) objectPath(key ObjectKey) (string, error) {
	rel, err := LocalObjectRelPath(key)
	if err != nil {
		return "", err
	}
	return filepath.Join(l.dataDir, rel), nil
}

func (l *localDataStore) isClosed() bool {
	l.mu.Lock()
	closed := l.closed
	l.mu.Unlock()
	return closed
}

func (l *localDataStore) acquireFD(key ObjectKey, create bool) (*fdEntry, error) {
	l.mu.Lock()
	if l.closed {
		l.mu.Unlock()
		return nil, ErrClosed
	}
	if e, ok := l.entries[key]; ok {
		e.refs++
		if e.elem != nil {
			l.lru.MoveToFront(e.elem)
		}
		l.mu.Unlock()
		return e, nil
	}
	l.mu.Unlock()

	path, err := l.objectPath(key)
	if err != nil {
		return nil, err
	}

	var f *os.File
	if create {
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			return nil, fmt.Errorf("objectstore: create shard dir: %w", err)
		}
		f, err = os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o600)
	} else {
		f, err = os.OpenFile(path, os.O_RDWR, 0)
	}
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, fmt.Errorf("%w: %w", ErrNotFound, err)
		}
		return nil, err
	}

	var toClose []*os.File
	l.mu.Lock()
	if l.closed {
		l.mu.Unlock()
		_ = f.Close()
		return nil, ErrClosed
	}
	if existing, ok := l.entries[key]; ok {
		existing.refs++
		if existing.elem != nil {
			l.lru.MoveToFront(existing.elem)
		}
		l.mu.Unlock()
		_ = f.Close()
		return existing, nil
	}

	entry := &fdEntry{
		key:  key,
		file: f,
		refs: 1,
	}
	entry.elem = l.lru.PushFront(entry)
	l.entries[key] = entry
	toClose = l.trimLRULocked()
	l.mu.Unlock()

	for _, cf := range toClose {
		_ = cf.Close()
	}
	return entry, nil
}

func (l *localDataStore) trimLRULocked() []*os.File {
	var toClose []*os.File
	for l.lru.Len() > l.maxFiles {
		victim := l.pickEvictionVictimLocked()
		if victim == nil {
			break
		}
		delete(l.entries, victim.key)
		if victim.elem != nil {
			l.lru.Remove(victim.elem)
			victim.elem = nil
		}
		victim.evicted = true
		if victim.refs == 0 && !victim.closed {
			victim.closed = true
			toClose = append(toClose, victim.file)
		}
	}
	return toClose
}

func (l *localDataStore) pickEvictionVictimLocked() *fdEntry {
	for el := l.lru.Back(); el != nil; el = el.Prev() {
		e := el.Value.(*fdEntry)
		if e.refs == 0 {
			return e
		}
	}
	if el := l.lru.Back(); el != nil {
		return el.Value.(*fdEntry)
	}
	return nil
}

func (l *localDataStore) releaseFD(entry *fdEntry) {
	if entry == nil {
		return
	}
	var fileToClose *os.File
	l.mu.Lock()
	entry.refs--
	if entry.refs == 0 && entry.evicted && !entry.closed {
		entry.closed = true
		fileToClose = entry.file
	}
	l.mu.Unlock()

	if fileToClose != nil {
		_ = fileToClose.Close()
	}
}

func (l *localDataStore) evictFD(key ObjectKey) {
	var fileToClose *os.File
	l.mu.Lock()
	if e, ok := l.entries[key]; ok {
		delete(l.entries, key)
		if e.elem != nil {
			l.lru.Remove(e.elem)
			e.elem = nil
		}
		e.evicted = true
		if e.refs == 0 && !e.closed {
			e.closed = true
			fileToClose = e.file
		}
	}
	l.mu.Unlock()

	if fileToClose != nil {
		_ = fileToClose.Close()
	}
}

func (l *localDataStore) ReadAt(key ObjectKey, dst []byte, off int64) (int, error) {
	if off < 0 {
		return 0, fmt.Errorf("%w: negative offset %d", ErrOutOfRange, off)
	}
	if len(dst) == 0 {
		return 0, nil
	}
	entry, err := l.acquireFD(key, false)
	if err != nil {
		return 0, err
	}
	defer l.releaseFD(entry)

	return entry.file.ReadAt(dst, off)
}

func (l *localDataStore) WriteChunk(key ObjectKey, off int64, data []byte, syncOnWrite bool) error {
	if off < 0 {
		return fmt.Errorf("%w: negative offset %d", ErrOutOfRange, off)
	}
	entry, err := l.acquireFD(key, true)
	if err != nil {
		return err
	}
	defer l.releaseFD(entry)

	written := 0
	for written < len(data) {
		n, err := entry.file.WriteAt(data[written:], off+int64(written))
		written += n
		if err != nil {
			return err
		}
		if n == 0 {
			return io.ErrShortWrite
		}
	}
	if syncOnWrite {
		if err := entry.file.Sync(); err != nil {
			return err
		}
	}
	return nil
}

func (l *localDataStore) CreateEmpty(key ObjectKey, syncOnWrite bool) error {
	if l.isClosed() {
		return ErrClosed
	}
	path, err := l.objectPath(key)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return fmt.Errorf("objectstore: create shard dir: %w", err)
	}
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return fmt.Errorf("objectstore: create object file: %w", err)
	}
	if syncOnWrite {
		if err := f.Sync(); err != nil {
			_ = f.Close()
			_ = os.Remove(path)
			return fmt.Errorf("objectstore: sync object file: %w", err)
		}
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(path)
		return fmt.Errorf("objectstore: close object file: %w", err)
	}
	return nil
}

func (l *localDataStore) AppendAt(key ObjectKey, off int64, data []byte, syncOnWrite bool) error {
	if off < 0 {
		return fmt.Errorf("%w: negative offset %d", ErrOutOfRange, off)
	}
	if len(data) == 0 {
		return nil
	}
	entry, err := l.acquireFD(key, false)
	if err != nil {
		return err
	}
	defer l.releaseFD(entry)

	written := 0
	for written < len(data) {
		n, err := entry.file.WriteAt(data[written:], off+int64(written))
		written += n
		if err != nil {
			if written > 0 {
				_ = entry.file.Truncate(off)
			}
			return err
		}
		if n == 0 {
			if written > 0 {
				_ = entry.file.Truncate(off)
			}
			return io.ErrShortWrite
		}
	}
	if syncOnWrite {
		if err := entry.file.Sync(); err != nil {
			_ = entry.file.Truncate(off)
			return fmt.Errorf("objectstore: sync object file: %w", err)
		}
	}
	return nil
}

func (l *localDataStore) SyncFile(key ObjectKey) error {
	entry, err := l.acquireFD(key, false)
	if err != nil {
		return err
	}
	defer l.releaseFD(entry)

	if err := entry.file.Sync(); err != nil {
		return fmt.Errorf("objectstore: sync object file: %w", err)
	}
	return nil
}

func (l *localDataStore) StatSize(key ObjectKey) (int64, error) {
	if l.isClosed() {
		return 0, ErrClosed
	}
	path, err := l.objectPath(key)
	if err != nil {
		return 0, err
	}
	info, err := os.Stat(path)
	if err != nil {
		return 0, err
	}
	if info.IsDir() {
		return 0, fmt.Errorf("%w: local object path is a directory", ErrIntegrityMismatch)
	}
	return info.Size(), nil
}

func hashFilePrefix(ctx context.Context, f *os.File, size int64) (hash.Hash, error) {
	hasher := sha256.New()
	if size == 0 {
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
		}
		return hasher, nil
	}

	buf := make([]byte, hashStreamBufSize)
	var off int64
	for off < size {
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
		}
		want := size - off
		if want > int64(len(buf)) {
			want = int64(len(buf))
		}
		n, readErr := f.ReadAt(buf[:want], off)
		if n > 0 {
			_, _ = hasher.Write(buf[:n])
			off += int64(n)
		}
		if readErr != nil {
			if errors.Is(readErr, io.EOF) && off == size {
				break
			}
			if errors.Is(readErr, io.EOF) {
				return nil, fmt.Errorf(
					"%w: local data file shorter than expected size %d (read %d)",
					ErrIntegrityMismatch,
					size,
					off,
				)
			}
			return nil, fmt.Errorf("objectstore: hash object file: %w", readErr)
		}
		if n == 0 {
			return nil, fmt.Errorf(
				"%w: local data file returned zero bytes at offset %d",
				ErrIntegrityMismatch,
				off,
			)
		}
	}

	return hasher, nil
}

func (l *localDataStore) HashPrefix(ctx context.Context, key ObjectKey, size int64) (hash.Hash, error) {
	if size < 0 {
		return nil, fmt.Errorf("%w: negative object size %d", ErrInvalidInput, size)
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}
	entry, err := l.acquireFD(key, false)
	if err != nil {
		return nil, err
	}
	defer l.releaseFD(entry)

	return hashFilePrefix(ctx, entry.file, size)
}

func (l *localDataStore) SyncAndHash(ctx context.Context, key ObjectKey, size int64, syncOnWrite bool) (string, error) {
	if size < 0 {
		return "", fmt.Errorf("%w: negative object size %d", ErrInvalidInput, size)
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return "", err
		}
	}
	entry, err := l.acquireFD(key, false)
	if err != nil {
		return "", err
	}
	defer l.releaseFD(entry)

	if syncOnWrite {
		if err := entry.file.Sync(); err != nil {
			return "", fmt.Errorf("objectstore: sync object file: %w", err)
		}
	}

	hasher, err := hashFilePrefix(ctx, entry.file, size)
	if err != nil {
		return "", err
	}
	return hex.EncodeToString(hasher.Sum(nil)), nil
}

func (l *localDataStore) Remove(key ObjectKey) error {
	path, err := l.objectPath(key)
	if err != nil {
		return err
	}
	l.evictFD(key)
	if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return nil
}

func (l *localDataStore) Close() error {
	var toClose []*os.File
	l.mu.Lock()
	if l.closed {
		l.mu.Unlock()
		return nil
	}
	l.closed = true
	for k, e := range l.entries {
		delete(l.entries, k)
		if e.elem != nil {
			l.lru.Remove(e.elem)
			e.elem = nil
		}
		e.evicted = true
		if e.refs == 0 && !e.closed {
			e.closed = true
			toClose = append(toClose, e.file)
		}
	}
	l.mu.Unlock()

	var errs []error
	for _, f := range toClose {
		if err := f.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}
