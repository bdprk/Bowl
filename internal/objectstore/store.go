package objectstore

import (
	"container/list"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"
)

var (
	_ Store  = (*localStore)(nil)
	_ Object = (*storeObject)(nil)
)

type chunkFlightKey struct {
	key ObjectKey
	idx int
}

type keyLockEntry struct {
	rw       sync.RWMutex
	commitRW sync.RWMutex
	gen      atomic.Uint64
	refs     int
}

type keyLockTable struct {
	mu      sync.Mutex
	entries map[ObjectKey]*keyLockEntry
}

func newKeyLockTable() *keyLockTable {
	return &keyLockTable{
		entries: make(map[ObjectKey]*keyLockEntry),
	}
}

func (t *keyLockTable) acquire(key ObjectKey) *keyLockEntry {
	t.mu.Lock()
	e, ok := t.entries[key]
	if !ok {
		e = &keyLockEntry{}
		t.entries[key] = e
	}
	e.refs++
	t.mu.Unlock()
	return e
}

func (t *keyLockTable) retain(e *keyLockEntry) {
	t.mu.Lock()
	e.refs++
	t.mu.Unlock()
}

func (t *keyLockTable) release(key ObjectKey, e *keyLockEntry) {
	t.mu.Lock()
	e.refs--
	if e.refs == 0 && t.entries[key] == e {
		delete(t.entries, key)
	}
	t.mu.Unlock()
}

func (t *keyLockTable) len() int {
	t.mu.Lock()
	n := len(t.entries)
	t.mu.Unlock()
	return n
}

type metaCacheEntry struct {
	key  ObjectKey
	rec  objectRecord
	elem *list.Element
}

type metaCache struct {
	mu       sync.Mutex
	capacity int
	entries  map[ObjectKey]*metaCacheEntry
	lru      *list.List
}

func newMetaCache(capacity int) *metaCache {
	if capacity <= 0 {
		capacity = 1024
	}
	return &metaCache{
		capacity: capacity,
		entries:  make(map[ObjectKey]*metaCacheEntry),
		lru:      list.New(),
	}
}

func (c *metaCache) get(key ObjectKey) (objectRecord, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	e, ok := c.entries[key]
	if !ok {
		return objectRecord{}, false
	}
	c.lru.MoveToFront(e.elem)
	return e.rec.clone(), true
}

func (c *metaCache) put(rec objectRecord) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if e, ok := c.entries[rec.Key]; ok {
		e.rec = rec.clone()
		c.lru.MoveToFront(e.elem)
		return
	}
	e := &metaCacheEntry{
		key: rec.Key,
		rec: rec.clone(),
	}
	e.elem = c.lru.PushFront(e)
	c.entries[rec.Key] = e
	c.evictOverflowLocked()
}

func (c *metaCache) merge(rec objectRecord) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if e, ok := c.entries[rec.Key]; ok {
		if e.rec.Size == rec.Size && e.rec.ChunkSize == rec.ChunkSize && e.rec.Bitmap != nil && rec.Bitmap != nil {
			_ = e.rec.Bitmap.Merge(rec.Bitmap)
			e.rec.CachedBytes = e.rec.Bitmap.CachedBytes()
			if e.rec.SHA256 == "" && rec.SHA256 != "" {
				e.rec.SHA256 = rec.SHA256
			}
			if e.rec.ETag == "" && rec.ETag != "" {
				e.rec.ETag = rec.ETag
			}
			e.rec.HasRemote = e.rec.HasRemote || rec.HasRemote
		} else {
			e.rec = rec.clone()
		}
		c.lru.MoveToFront(e.elem)
		return
	}
	e := &metaCacheEntry{
		key: rec.Key,
		rec: rec.clone(),
	}
	e.elem = c.lru.PushFront(e)
	c.entries[rec.Key] = e
	c.evictOverflowLocked()
}

func (c *metaCache) evictOverflowLocked() {
	for c.lru.Len() > c.capacity {
		back := c.lru.Back()
		if back == nil {
			break
		}
		victim := back.Value.(*metaCacheEntry)
		c.lru.Remove(back)
		delete(c.entries, victim.key)
	}
}

func (c *metaCache) delete(key ObjectKey) {
	c.mu.Lock()
	if e, ok := c.entries[key]; ok {
		c.lru.Remove(e.elem)
		delete(c.entries, key)
	}
	c.mu.Unlock()
}

func (c *metaCache) clear() {
	c.mu.Lock()
	c.entries = make(map[ObjectKey]*metaCacheEntry)
	c.lru.Init()
	c.mu.Unlock()
}

type localStore struct {
	opts        Options
	meta        *metadataStore
	local       *localDataStore
	cache       *metaCache
	keyLocks    *keyLockTable
	readSem     chan struct{}
	headFlight  flightGroup[ObjectKey, objectRecord]
	chunkFlight flightGroup[chunkFlightKey, struct{}]

	closeMu sync.RWMutex
	closed  bool
}

func Open(opts Options) (Store, error) {
	norm, err := opts.Normalize()
	if err != nil {
		return nil, err
	}

	if err := os.MkdirAll(filepath.Join(norm.DataDir, "tmp"), 0o755); err != nil {
		return nil, fmt.Errorf("objectstore: create tmp dir: %w", err)
	}
	if err := os.MkdirAll(filepath.Join(norm.DataDir, "objects"), 0o755); err != nil {
		return nil, fmt.Errorf("objectstore: create objects dir: %w", err)
	}

	meta, err := openMetadataStore(filepath.Join(norm.DataDir, "meta.db"))
	if err != nil {
		return nil, err
	}

	local := newLocalDataStore(norm.DataDir, norm.MaxOpenFiles)
	cacheCap := max(1024, norm.MaxOpenFiles*16)

	return &localStore{
		opts:     norm,
		meta:     meta,
		local:    local,
		cache:    newMetaCache(cacheCap),
		keyLocks: newKeyLockTable(),
		readSem:  make(chan struct{}, norm.MaxReadConcurrency),
	}, nil
}

func (s *localStore) isClosed() bool {
	s.closeMu.RLock()
	closed := s.closed
	s.closeMu.RUnlock()
	return closed
}

func (s *localStore) checkOpenAndAcquireKeyLock(key ObjectKey) (*keyLockEntry, error) {
	s.closeMu.RLock()
	if s.closed {
		s.closeMu.RUnlock()
		return nil, ErrClosed
	}
	kl := s.keyLocks.acquire(key)
	s.closeMu.RUnlock()
	return kl, nil
}

func (s *localStore) Put(ctx context.Context, payload io.Reader) (ObjectKey, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if s.isClosed() {
		return "", ErrClosed
	}
	if payload == nil {
		return "", fmt.Errorf("%w: payload must not be nil", ErrInvalidInput)
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}

	key, err := GenerateObjectKey()
	if err != nil {
		return "", err
	}

	kl, err := s.checkOpenAndAcquireKeyLock(key)
	if err != nil {
		return "", err
	}
	defer s.keyLocks.release(key, kl)

	kl.rw.Lock()
	defer kl.rw.Unlock()

	if s.isClosed() {
		return "", ErrClosed
	}

	size, sha256Hex, err := s.local.PutStream(ctx, key, payload, *s.opts.SyncOnWrite)
	if err != nil {
		return "", err
	}

	bm, err := newFullChunkBitmap(size, s.opts.ChunkSize)
	if err != nil {
		_ = s.local.Remove(key)
		return "", err
	}

	rec := objectRecord{
		Key:         key,
		Size:        size,
		ChunkSize:   s.opts.ChunkSize,
		SHA256:      sha256Hex,
		ETag:        "",
		HasRemote:   false,
		Bitmap:      bm,
		CachedBytes: size,
		CreatedAt:   time.Now().UnixNano(),
	}

	if err := s.meta.PutNew(ctx, rec); err != nil {
		_ = s.local.Remove(key)
		return "", err
	}

	s.cache.put(rec)
	return key, nil
}

func (s *localStore) Open(ctx context.Context, key ObjectKey) (Object, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	meta, err := s.Stat(ctx, key)
	if err != nil {
		return nil, err
	}
	return &storeObject{
		store: s,
		ctx:   ctx,
		key:   key,
		size:  meta.Size,
	}, nil
}

func (s *localStore) Stat(ctx context.Context, key ObjectKey) (ObjectMeta, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if s.isClosed() {
		return ObjectMeta{}, ErrClosed
	}
	if err := ValidateKey(key); err != nil {
		return ObjectMeta{}, err
	}
	if err := ctx.Err(); err != nil {
		return ObjectMeta{}, err
	}

	kl, err := s.checkOpenAndAcquireKeyLock(key)
	if err != nil {
		return ObjectMeta{}, err
	}
	defer s.keyLocks.release(key, kl)

	kl.rw.RLock()
	defer kl.rw.RUnlock()

	if s.isClosed() {
		return ObjectMeta{}, ErrClosed
	}

	rec, err := s.resolveMetadataLocked(ctx, key, kl)
	if err != nil {
		return ObjectMeta{}, err
	}
	return rec.toObjectMeta(), nil
}

func (s *localStore) ReadAt(ctx context.Context, key ObjectKey, dst []byte, off int64) (int, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if s.isClosed() {
		return 0, ErrClosed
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

	kl, err := s.checkOpenAndAcquireKeyLock(key)
	if err != nil {
		return 0, err
	}
	defer s.keyLocks.release(key, kl)

	kl.rw.RLock()
	defer kl.rw.RUnlock()

	if s.isClosed() {
		return 0, ErrClosed
	}

	rec, err := s.resolveMetadataLocked(ctx, key, kl)
	if err != nil {
		return 0, err
	}
	if len(dst) == 0 {
		return 0, nil
	}
	if off >= rec.Size {
		return 0, io.EOF
	}

	avail := rec.Size - off
	want := int64(len(dst))
	hitEOF := false
	if want > avail {
		want = avail
		hitEOF = true
	}
	end := off + want

	firstChunk := int(off / rec.ChunkSize)
	lastChunk := int((end - 1) / rec.ChunkSize)
	missing := rec.Bitmap.MissingInRange(firstChunk, lastChunk)

	if len(missing) > 0 {
		if s.opts.Remote == nil || !rec.HasRemote {
			return 0, fmt.Errorf("%w: missing local chunks for %s without remote backend", ErrRemoteUnavailable, key)
		}
		if err := s.fetchMissingChunksLocked(ctx, rec, missing, kl); err != nil {
			return 0, err
		}
	}

	n, err := s.local.ReadAt(key, dst[:want], off)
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

func (s *localStore) Delete(ctx context.Context, key ObjectKey) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if s.isClosed() {
		return ErrClosed
	}
	if err := ValidateKey(key); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	kl, err := s.checkOpenAndAcquireKeyLock(key)
	if err != nil {
		return err
	}
	defer s.keyLocks.release(key, kl)

	kl.rw.Lock()
	defer kl.rw.Unlock()

	if s.isClosed() {
		return ErrClosed
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	kl.commitRW.Lock()
	kl.gen.Add(1)
	kl.commitRW.Unlock()

	s.cache.delete(key)
	s.local.evictFD(key)

	existedLocally := false
	hasRemote := false
	rec, err := s.meta.Get(ctx, key)
	if err == nil {
		existedLocally = true
		hasRemote = rec.HasRemote
	} else if !errors.Is(err, ErrNotFound) {
		return err
	}

	if s.opts.Remote != nil && (!existedLocally || hasRemote) {
		remoteKey, err := RemoteObjectKey(key)
		if err != nil {
			return err
		}
		if err := s.opts.Remote.Delete(ctx, remoteKey); err != nil {
			return err
		}
	}

	if err := s.meta.Delete(ctx, key); err != nil {
		return err
	}
	if err := s.local.Remove(key); err != nil {
		return err
	}
	s.cache.delete(key)
	return nil
}

func (s *localStore) Close() error {
	s.closeMu.Lock()
	if s.closed {
		s.closeMu.Unlock()
		return nil
	}
	s.closed = true
	s.closeMu.Unlock()

	localErr := s.local.Close()
	metaErr := s.meta.Close()
	s.cache.clear()
	return errors.Join(localErr, metaErr)
}

func (s *localStore) resolveMetadataLocked(
	ctx context.Context,
	key ObjectKey,
	kl *keyLockEntry,
) (objectRecord, error) {
	if rec, ok := s.cache.get(key); ok {
		return rec, nil
	}
	rec, err := s.meta.Get(ctx, key)
	if err == nil {
		s.cache.merge(rec)
		return rec, nil
	}
	if !errors.Is(err, ErrNotFound) {
		return objectRecord{}, err
	}
	if s.opts.Remote == nil {
		return objectRecord{}, ErrNotFound
	}

	remoteKey, err := RemoteObjectKey(key)
	if err != nil {
		return objectRecord{}, err
	}

	startGen := kl.gen.Load()
	onStart := func() func() {
		s.keyLocks.retain(kl)
		return func() {
			s.keyLocks.release(key, kl)
		}
	}

	return s.headFlight.doWithHook(ctx, key, onStart, func(flightCtx context.Context) (objectRecord, error) {
		kl.commitRW.RLock()
		if kl.gen.Load() != startGen {
			kl.commitRW.RUnlock()
			return objectRecord{}, ErrNotFound
		}
		if err := flightCtx.Err(); err != nil {
			kl.commitRW.RUnlock()
			return objectRecord{}, err
		}
		if cached, ok := s.cache.get(key); ok {
			kl.commitRW.RUnlock()
			return cached, nil
		}
		if existing, err := s.meta.Get(flightCtx, key); err == nil {
			s.cache.merge(existing)
			kl.commitRW.RUnlock()
			return existing, nil
		} else if !errors.Is(err, ErrNotFound) {
			kl.commitRW.RUnlock()
			return objectRecord{}, err
		}
		kl.commitRW.RUnlock()

		rm, err := s.opts.Remote.Head(flightCtx, remoteKey)
		if err != nil {
			return objectRecord{}, err
		}
		if rm.Size < 0 {
			return objectRecord{}, fmt.Errorf("%w: remote head returned negative size %d", ErrIntegrityMismatch, rm.Size)
		}

		bm, err := newEmptyChunkBitmap(rm.Size, s.opts.ChunkSize)
		if err != nil {
			return objectRecord{}, err
		}

		candidate := objectRecord{
			Key:         key,
			Size:        rm.Size,
			ChunkSize:   s.opts.ChunkSize,
			SHA256:      rm.SHA256,
			ETag:        rm.ETag,
			HasRemote:   true,
			Bitmap:      bm,
			CachedBytes: 0,
			CreatedAt:   time.Now().UnixNano(),
		}

		kl.commitRW.RLock()
		if kl.gen.Load() != startGen {
			kl.commitRW.RUnlock()
			return objectRecord{}, ErrNotFound
		}
		if err := flightCtx.Err(); err != nil {
			kl.commitRW.RUnlock()
			return objectRecord{}, err
		}
		stored, err := s.meta.InsertIfAbsent(flightCtx, candidate)
		if err != nil {
			kl.commitRW.RUnlock()
			return objectRecord{}, err
		}
		s.cache.merge(stored)
		kl.commitRW.RUnlock()
		return stored, nil
	})
}

func (s *localStore) fetchMissingChunksLocked(
	ctx context.Context,
	rec objectRecord,
	missing []int,
	kl *keyLockEntry,
) error {
	if len(missing) == 1 {
		return s.fetchChunkLocked(ctx, rec, missing[0], kl)
	}

	fetchCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	var (
		nextIdx  atomic.Int64
		errOnce  sync.Once
		firstErr error
		wg       sync.WaitGroup
	)

	workers := min(len(missing), s.opts.MaxReadConcurrency)
	wg.Add(workers)
	for range workers {
		go func() {
			defer wg.Done()
			for {
				i := int(nextIdx.Add(1) - 1)
				if i >= len(missing) {
					return
				}
				if fetchCtx.Err() != nil {
					return
				}
				if err := s.fetchChunkLocked(fetchCtx, rec, missing[i], kl); err != nil {
					errOnce.Do(func() {
						firstErr = err
						cancel()
					})
					return
				}
			}
		}()
	}

	wg.Wait()
	if firstErr != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr
		}
		return firstErr
	}
	return ctx.Err()
}

func (s *localStore) fetchChunkLocked(
	ctx context.Context,
	rec objectRecord,
	chunkIdx int,
	kl *keyLockEntry,
) error {
	remoteKey, err := RemoteObjectKey(rec.Key)
	if err != nil {
		return err
	}

	startGen := kl.gen.Load()
	fk := chunkFlightKey{key: rec.Key, idx: chunkIdx}
	onStart := func() func() {
		s.keyLocks.retain(kl)
		return func() {
			s.keyLocks.release(rec.Key, kl)
		}
	}

	_, err = s.chunkFlight.doWithHook(ctx, fk, onStart, func(flightCtx context.Context) (struct{}, error) {
		if cached, ok := s.cache.get(rec.Key); ok && cached.Bitmap.Has(chunkIdx) {
			return struct{}{}, nil
		}

		select {
		case s.readSem <- struct{}{}:
			defer func() { <-s.readSem }()
		case <-flightCtx.Done():
			return struct{}{}, flightCtx.Err()
		}

		if cached, ok := s.cache.get(rec.Key); ok && cached.Bitmap.Has(chunkIdx) {
			return struct{}{}, nil
		}

		chunkOff := rec.Bitmap.ChunkOffset(chunkIdx)
		expectedLen := rec.Bitmap.ChunkLen(chunkIdx)

		rc, err := s.opts.Remote.GetRange(flightCtx, remoteKey, chunkOff, expectedLen)
		if err != nil {
			return struct{}{}, err
		}
		if rc == nil {
			return struct{}{}, fmt.Errorf("%w: remote GetRange returned nil reader", ErrRemoteUnavailable)
		}

		chunkData, err := readExactChunk(flightCtx, rc, expectedLen)
		if err != nil {
			return struct{}{}, err
		}

		kl.commitRW.RLock()
		if kl.gen.Load() != startGen {
			kl.commitRW.RUnlock()
			return struct{}{}, ErrNotFound
		}
		if err := flightCtx.Err(); err != nil {
			kl.commitRW.RUnlock()
			return struct{}{}, err
		}
		if err := s.local.WriteChunk(rec.Key, chunkOff, chunkData, *s.opts.SyncOnWrite); err != nil {
			kl.commitRW.RUnlock()
			return struct{}{}, err
		}
		updated, err := s.meta.MarkChunkCached(flightCtx, rec.Key, chunkIdx)
		if err != nil {
			kl.commitRW.RUnlock()
			return struct{}{}, err
		}
		s.cache.merge(updated)
		kl.commitRW.RUnlock()
		return struct{}{}, nil
	})
	return err
}

func readExactChunk(ctx context.Context, rc io.ReadCloser, expectedLen int64) ([]byte, error) {
	if rc == nil {
		return nil, fmt.Errorf("%w: remote GetRange returned nil reader", ErrRemoteUnavailable)
	}
	buf := make([]byte, expectedLen+1)
	var total int64
	zeroReads := 0
	for total < expectedLen+1 {
		if err := ctx.Err(); err != nil {
			_ = rc.Close()
			return nil, err
		}
		n, err := rc.Read(buf[total:])
		if n > 0 {
			total += int64(n)
			zeroReads = 0
		} else if err == nil {
			zeroReads++
			if zeroReads >= 100 {
				_ = rc.Close()
				return nil, io.ErrNoProgress
			}
		}
		if err == io.EOF {
			break
		}
		if err != nil {
			_ = rc.Close()
			return nil, err
		}
	}
	if err := rc.Close(); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if total != expectedLen {
		return nil, fmt.Errorf(
			"%w: remote range length mismatch: got %d bytes, expected %d",
			ErrIntegrityMismatch,
			total,
			expectedLen,
		)
	}
	return buf[:expectedLen], nil
}

type storeObject struct {
	store  *localStore
	ctx    context.Context
	key    ObjectKey
	size   int64
	mu     sync.Mutex
	offset int64
	closed atomic.Bool
}

func (o *storeObject) Stat() (ObjectMeta, error) {
	if o.closed.Load() {
		return ObjectMeta{}, ErrClosed
	}
	return o.store.Stat(o.ctx, o.key)
}

func (o *storeObject) Read(p []byte) (int, error) {
	if o.closed.Load() {
		return 0, ErrClosed
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.closed.Load() {
		return 0, ErrClosed
	}
	n, err := o.store.ReadAt(o.ctx, o.key, p, o.offset)
	if n > 0 {
		o.offset += int64(n)
	}
	return n, err
}

func (o *storeObject) ReadAt(p []byte, off int64) (int, error) {
	if o.closed.Load() {
		return 0, ErrClosed
	}
	return o.store.ReadAt(o.ctx, o.key, p, off)
}

func (o *storeObject) Seek(offset int64, whence int) (int64, error) {
	if o.closed.Load() || o.store.isClosed() {
		return 0, ErrClosed
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.closed.Load() || o.store.isClosed() {
		return 0, ErrClosed
	}

	var (
		target int64
		ok     bool
	)
	switch whence {
	case io.SeekStart:
		target = offset
		ok = true
	case io.SeekCurrent:
		target, ok = addInt64Checked(o.offset, offset)
	case io.SeekEnd:
		target, ok = addInt64Checked(o.size, offset)
	default:
		return 0, fmt.Errorf("%w: invalid seek whence %d", ErrInvalidInput, whence)
	}
	if !ok || target < 0 {
		return 0, fmt.Errorf("%w: seek offset out of range", ErrOutOfRange)
	}
	o.offset = target
	return target, nil
}

func (o *storeObject) Close() error {
	o.closed.Store(true)
	return nil
}

func addInt64Checked(base, delta int64) (int64, bool) {
	if delta > 0 && base > math.MaxInt64-delta {
		return 0, false
	}
	if delta < 0 && base < math.MinInt64-delta {
		return 0, false
	}
	return base + delta, true
}
