package objectstore

import (
	"container/list"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/starsrc/bowl/internal/objectstore/metadata"
	"github.com/starsrc/bowl/internal/objectstore/metadata/sqlcgen"
)

const (
	DefaultMaxObjectSize int64 = 64 << 20
	MinObjectSize        int64 = 64 << 10
	DefaultReadCacheSize       = 256
)

type ObjectKey string

type Extent struct {
	Key    ObjectKey
	Offset int64
	Length int64
}

type ObjectMeta struct {
	Key  ObjectKey
	Size int64
}

type Options struct {
	DB            *pgxpool.Pool
	DataDir       string
	MaxObjectSize int64
	ReadCacheSize int
	SkipMigrate   bool
}

func (o Options) Normalize() (Options, error) {
	if strings.TrimSpace(o.DataDir) == "" {
		return Options{}, fmt.Errorf("%w: DataDir must not be empty", ErrInvalidInput)
	}
	o.DataDir = filepath.Clean(o.DataDir)

	if o.MaxObjectSize == 0 {
		o.MaxObjectSize = DefaultMaxObjectSize
	} else if o.MaxObjectSize < MinObjectSize {
		return Options{}, fmt.Errorf(
			"%w: MaxObjectSize %d must be at least %d",
			ErrInvalidInput,
			o.MaxObjectSize,
			MinObjectSize,
		)
	}
	if o.ReadCacheSize < 0 {
		return Options{}, fmt.Errorf(
			"%w: ReadCacheSize %d must not be negative",
			ErrInvalidInput,
			o.ReadCacheSize,
		)
	}
	if o.ReadCacheSize == 0 {
		o.ReadCacheSize = DefaultReadCacheSize
	}
	return o, nil
}

type Store interface {
	Put(ctx context.Context, payload io.Reader) ([]Extent, error)
	Stat(ctx context.Context, key ObjectKey) (ObjectMeta, error)
	ReadAt(ctx context.Context, key ObjectKey, dst []byte, off int64) (int, error)
	Delete(ctx context.Context, key ObjectKey) error
}

var (
	ErrNilContext        = errors.New("objectstore: nil context")
	ErrNotFound          = errors.New("objectstore: object not found")
	ErrInvalidInput      = errors.New("objectstore: invalid input")
	ErrOutOfRange        = errors.New("objectstore: offset out of range")
	ErrIntegrityMismatch = errors.New("objectstore: integrity mismatch")
)

var (
	_ Store     = (*localStore)(nil)
	_ io.Closer = (*localStore)(nil)
)

type cachedObject struct {
	key     ObjectKey
	size    int64
	file    *os.File
	refs    int32
	evicted bool
	elem    *list.Element
}

type readCache struct {
	mu        sync.Mutex
	maxSize   int
	deleteGen uint64
	entries   map[ObjectKey]*cachedObject
	lru       *list.List
}

func newReadCache(maxSize int) *readCache {
	return &readCache{
		maxSize: maxSize,
		entries: make(map[ObjectKey]*cachedObject),
		lru:     list.New(),
	}
}

func (c *readCache) get(key ObjectKey) (*cachedObject, uint64) {
	c.mu.Lock()
	entry, ok := c.entries[key]
	if !ok {
		gen := c.deleteGen
		c.mu.Unlock()
		return nil, gen
	}
	entry.refs++
	c.lru.MoveToFront(entry.elem)
	c.mu.Unlock()
	return entry, 0
}

func (c *readCache) putAndPin(key ObjectKey, size int64, file *os.File, gen uint64) *cachedObject {
	var toClose []*os.File

	c.mu.Lock()
	if c.maxSize <= 0 || c.deleteGen != gen {
		c.mu.Unlock()
		return &cachedObject{
			key:     key,
			size:    size,
			file:    file,
			refs:    1,
			evicted: true,
		}
	}
	if existing, ok := c.entries[key]; ok {
		existing.refs++
		c.lru.MoveToFront(existing.elem)
		c.mu.Unlock()
		_ = file.Close()
		return existing
	}

	entry := &cachedObject{
		key:  key,
		size: size,
		file: file,
		refs: 1,
	}
	entry.elem = c.lru.PushFront(entry)
	c.entries[key] = entry

	for len(c.entries) > c.maxSize {
		back := c.lru.Back()
		if back == nil {
			break
		}
		victim := back.Value.(*cachedObject)
		c.lru.Remove(back)
		delete(c.entries, victim.key)
		victim.elem = nil
		victim.evicted = true
		if victim.refs == 0 && victim.file != nil {
			toClose = append(toClose, victim.file)
			victim.file = nil
		}
	}
	c.mu.Unlock()

	for _, f := range toClose {
		_ = f.Close()
	}
	return entry
}

func (c *readCache) release(entry *cachedObject) {
	c.mu.Lock()
	entry.refs--
	var toClose *os.File
	if entry.refs == 0 && entry.evicted && entry.file != nil {
		toClose = entry.file
		entry.file = nil
	}
	c.mu.Unlock()

	if toClose != nil {
		_ = toClose.Close()
	}
}

func (c *readCache) evict(key ObjectKey) {
	c.mu.Lock()
	c.deleteGen++
	entry, ok := c.entries[key]
	if !ok {
		c.mu.Unlock()
		return
	}
	c.lru.Remove(entry.elem)
	delete(c.entries, key)
	entry.elem = nil
	entry.evicted = true
	var toClose *os.File
	if entry.refs == 0 && entry.file != nil {
		toClose = entry.file
		entry.file = nil
	}
	c.mu.Unlock()

	if toClose != nil {
		_ = toClose.Close()
	}
}

func (c *readCache) closeAll() error {
	c.mu.Lock()
	c.deleteGen++
	toClose := make([]*os.File, 0, len(c.entries))
	for _, entry := range c.entries {
		entry.elem = nil
		entry.evicted = true
		if entry.refs == 0 && entry.file != nil {
			toClose = append(toClose, entry.file)
			entry.file = nil
		}
	}
	clear(c.entries)
	c.lru.Init()
	c.mu.Unlock()

	var firstErr error
	for _, f := range toClose {
		if err := f.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

type localStore struct {
	opts      Options
	queries   *sqlcgen.Queries
	readCache *readCache
}

func Migrate(ctx context.Context, db *pgxpool.Pool) error {
	if ctx == nil {
		return ErrNilContext
	}
	if err := metadata.Migrate(ctx, db); err != nil {
		if errors.Is(err, metadata.ErrNilContext) {
			return fmt.Errorf("%w: %w", ErrNilContext, err)
		}
		if errors.Is(err, metadata.ErrInvalidInput) {
			return fmt.Errorf("%w: %w", ErrInvalidInput, err)
		}
		return err
	}
	return nil
}

func New(ctx context.Context, opts Options) (Store, error) {
	if ctx == nil {
		return nil, ErrNilContext
	}
	if opts.DB == nil {
		return nil, fmt.Errorf("%w: DB must not be nil", ErrInvalidInput)
	}
	norm, err := opts.Normalize()
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	if err := os.MkdirAll(filepath.Join(norm.DataDir, "objects"), 0o755); err != nil {
		return nil, fmt.Errorf("objectstore: create objects dir: %w", err)
	}

	if !norm.SkipMigrate {
		if err := Migrate(ctx, norm.DB); err != nil {
			return nil, err
		}
	}

	return &localStore{
		opts:      norm,
		queries:   sqlcgen.New(norm.DB),
		readCache: newReadCache(norm.ReadCacheSize),
	}, nil
}

func (s *localStore) Close() error {
	return s.readCache.closeAll()
}

func (s *localStore) objectPath(key ObjectKey) (string, error) {
	rel, err := LocalObjectRelPath(key)
	if err != nil {
		return "", err
	}
	return filepath.Join(s.opts.DataDir, rel), nil
}

func (s *localStore) Stat(ctx context.Context, key ObjectKey) (ObjectMeta, error) {
	if ctx == nil {
		return ObjectMeta{}, ErrNilContext
	}
	if err := ValidateKey(key); err != nil {
		return ObjectMeta{}, err
	}
	if err := ctx.Err(); err != nil {
		return ObjectMeta{}, err
	}

	row, err := s.queries.GetObject(ctx, string(key))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return ObjectMeta{}, ErrNotFound
		}
		return ObjectMeta{}, err
	}
	return ObjectMeta{
		Key:  ObjectKey(row.Key),
		Size: row.Size,
	}, nil
}

func readAtFromFile(f *os.File, size int64, dst []byte, off int64) (int, error) {
	if len(dst) == 0 {
		return 0, nil
	}
	if off >= size {
		return 0, io.EOF
	}

	avail := size - off
	want := int64(len(dst))
	hitEOF := false
	if want > avail {
		want = avail
		hitEOF = true
	}

	n, err := f.ReadAt(dst[:want], off)
	if errors.Is(err, io.EOF) && int64(n) == want {
		err = nil
	}
	if err != nil {
		return n, err
	}
	if hitEOF {
		return n, io.EOF
	}
	return n, nil
}

func (s *localStore) ReadAt(ctx context.Context, key ObjectKey, dst []byte, off int64) (int, error) {
	if ctx == nil {
		return 0, ErrNilContext
	}
	if err := ValidateKey(key); err != nil {
		return 0, err
	}
	if off < 0 {
		return 0, fmt.Errorf("%w: negative offset %d", ErrOutOfRange, off)
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}

	entry, gen := s.readCache.get(key)
	if entry != nil {
		defer s.readCache.release(entry)
		return readAtFromFile(entry.file, entry.size, dst, off)
	}

	row, err := s.queries.GetObject(ctx, string(key))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return 0, ErrNotFound
		}
		return 0, err
	}
	if len(dst) == 0 {
		return 0, nil
	}
	if off >= row.Size {
		return 0, io.EOF
	}

	path, err := s.objectPath(key)
	if err != nil {
		return 0, err
	}
	f, err := os.Open(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return 0, fmt.Errorf("%w: %w", ErrNotFound, err)
		}
		return 0, err
	}

	pinned := s.readCache.putAndPin(key, row.Size, f, gen)
	defer s.readCache.release(pinned)
	return readAtFromFile(pinned.file, pinned.size, dst, off)
}

func (s *localStore) Delete(ctx context.Context, key ObjectKey) error {
	if ctx == nil {
		return ErrNilContext
	}
	if err := ValidateKey(key); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	path, err := s.objectPath(key)
	if err != nil {
		return err
	}
	if err := s.queries.DeleteObject(ctx, string(key)); err != nil {
		return err
	}
	if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		s.readCache.evict(key)
		return err
	}
	s.readCache.evict(key)
	return nil
}
