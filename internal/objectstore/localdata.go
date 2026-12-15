package objectstore

import (
	"container/list"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"

	"github.com/google/uuid"
)

const putStreamBufSize = 32 << 10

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
	tmpDir   string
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
		tmpDir:   filepath.Join(dataDir, "tmp"),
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

func (l *localDataStore) PutStream(
	ctx context.Context,
	key ObjectKey,
	payload io.Reader,
	syncOnWrite bool,
) (int64, string, error) {
	if payload == nil {
		return 0, "", fmt.Errorf("%w: payload must not be nil", ErrInvalidInput)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return 0, "", err
	}
	finalPath, err := l.objectPath(key)
	if err != nil {
		return 0, "", err
	}

	tmpID, err := uuid.NewV7()
	if err != nil {
		return 0, "", fmt.Errorf("objectstore: generate temp file id: %w", err)
	}
	tmpPath := filepath.Join(l.tmpDir, tmpID.String()+".tmp")
	f, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return 0, "", fmt.Errorf("objectstore: create temp file: %w", err)
	}

	fileClosed := false
	committed := false
	defer func() {
		if !fileClosed {
			_ = f.Close()
		}
		if !committed {
			_ = os.Remove(tmpPath)
		}
	}()

	hasher := sha256.New()
	buf := make([]byte, putStreamBufSize)
	var total int64

	for {
		if err := ctx.Err(); err != nil {
			return 0, "", err
		}
		n, readErr := payload.Read(buf)
		if n > 0 {
			if err := ctx.Err(); err != nil {
				return 0, "", err
			}
			chunk := buf[:n]
			if err := writeAll(f, chunk); err != nil {
				return 0, "", fmt.Errorf("objectstore: write temp file: %w", err)
			}
			_, _ = hasher.Write(chunk)
			total += int64(n)
		}
		if readErr == io.EOF {
			break
		}
		if readErr != nil {
			return 0, "", readErr
		}
	}

	if err := ctx.Err(); err != nil {
		return 0, "", err
	}
	if syncOnWrite {
		if err := f.Sync(); err != nil {
			return 0, "", fmt.Errorf("objectstore: sync temp file: %w", err)
		}
	}
	fileClosed = true
	if err := f.Close(); err != nil {
		return 0, "", fmt.Errorf("objectstore: close temp file: %w", err)
	}

	if err := os.MkdirAll(filepath.Dir(finalPath), 0o755); err != nil {
		return 0, "", fmt.Errorf("objectstore: create shard dir: %w", err)
	}
	l.evictFD(key)
	if err := os.Rename(tmpPath, finalPath); err != nil {
		return 0, "", fmt.Errorf("objectstore: commit object file: %w", err)
	}
	committed = true

	return total, hex.EncodeToString(hasher.Sum(nil)), nil
}

func writeAll(w io.Writer, data []byte) error {
	for len(data) > 0 {
		n, err := w.Write(data)
		data = data[n:]
		if err != nil {
			return err
		}
		if n == 0 {
			return io.ErrShortWrite
		}
	}
	return nil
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
