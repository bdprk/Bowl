package objectstore

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

func TestMetadataStoreConcurrentMarkChunkCachedAndInsertIfAbsent(t *testing.T) {
	dir := t.TempDir()
	ms, err := openMetadataStore(filepath.Join(dir, "meta.db"))
	if err != nil {
		t.Fatalf("openMetadataStore() error = %v", err)
	}
	defer ms.Close()

	ctx := context.Background()

	if _, err := ms.readDB.ExecContext(ctx, "DELETE FROM objects"); err == nil {
		t.Fatal("readDB unexpectedly allowed write statement")
	}

	const chunkSize int64 = MinChunkSize
	const numChunks = 32
	const objSize = chunkSize*(numChunks-1) + 12345
	key := ObjectKey("concurrent-bitmap-key")

	var insertWG sync.WaitGroup
	inserted := make([]objectRecord, 16)
	insertErrs := make([]error, 16)
	for i := range 16 {
		insertWG.Add(1)
		go func(idx int) {
			defer insertWG.Done()
			bm, err := newEmptyChunkBitmap(objSize, chunkSize)
			if err != nil {
				insertErrs[idx] = err
				return
			}
			rec := objectRecord{
				Key:       key,
				Size:      objSize,
				ChunkSize: chunkSize,
				ETag:      "etag",
				HasRemote: true,
				Bitmap:    bm,
				CreatedAt: int64(1000 + idx),
			}
			inserted[idx], insertErrs[idx] = ms.InsertIfAbsent(ctx, rec)
		}(i)
	}
	insertWG.Wait()

	var convergedCreatedAt int64
	for i := range 16 {
		if insertErrs[i] != nil {
			t.Fatalf("InsertIfAbsent(%d) error = %v", i, insertErrs[i])
		}
		if i == 0 {
			convergedCreatedAt = inserted[i].CreatedAt
		} else if inserted[i].CreatedAt != convergedCreatedAt {
			t.Fatalf("InsertIfAbsent(%d) did not converge: got createdAt=%d, want %d", i, inserted[i].CreatedAt, convergedCreatedAt)
		}
	}

	var markWG sync.WaitGroup
	markErrs := make([]error, numChunks)
	for idx := range numChunks {
		markWG.Add(1)
		go func(chunkIdx int) {
			defer markWG.Done()
			_, markErrs[chunkIdx] = ms.MarkChunkCached(ctx, key, chunkIdx)
		}(idx)
	}
	markWG.Wait()

	for idx, err := range markErrs {
		if err != nil {
			t.Fatalf("MarkChunkCached(%d) error = %v", idx, err)
		}
	}

	got, err := ms.Get(ctx, key)
	if err != nil {
		t.Fatalf("Get() error = %v", err)
	}
	if !got.Bitmap.IsFull() || got.Bitmap.CacheState() != CacheFull || got.CachedBytes != objSize {
		t.Fatalf("after concurrent MarkChunkCached: state=%q cached=%d want=%d", got.Bitmap.CacheState(), got.CachedBytes, objSize)
	}

	if _, err := ms.MarkChunkCached(ctx, "missing-key", 0); !errors.Is(err, ErrNotFound) {
		t.Fatalf("MarkChunkCached(missing) error = %v, want ErrNotFound", err)
	}
}

func TestLocalDataStoreRefcountedEvictionAndRemove(t *testing.T) {
	dir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dir, "tmp"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(dir, "objects"), 0o755); err != nil {
		t.Fatal(err)
	}

	lds := newLocalDataStore(dir, 2)
	defer lds.Close()

	k1 := ObjectKey("fd-obj-1")
	k2 := ObjectKey("fd-obj-2")
	k3 := ObjectKey("fd-obj-3")
	data1 := bytes.Repeat([]byte("a"), 4096)
	data2 := bytes.Repeat([]byte("b"), 4096)
	data3 := bytes.Repeat([]byte("c"), 4096)

	if err := lds.WriteChunk(k1, 0, data1, false); err != nil {
		t.Fatalf("WriteChunk(k1) error = %v", err)
	}
	if err := lds.WriteChunk(k2, 0, data2, false); err != nil {
		t.Fatalf("WriteChunk(k2) error = %v", err)
	}

	entry1, err := lds.acquireFD(k1, false)
	if err != nil {
		t.Fatalf("acquireFD(k1) error = %v", err)
	}

	if err := lds.WriteChunk(k3, 0, data3, false); err != nil {
		t.Fatalf("WriteChunk(k3) error = %v", err)
	}
	if err := lds.Remove(k1); err != nil {
		t.Fatalf("Remove(k1) while active ref held error = %v", err)
	}

	buf := make([]byte, len(data1))
	n, err := entry1.file.ReadAt(buf, 0)
	if err != nil || n != len(data1) || !bytes.Equal(buf, data1) {
		t.Fatalf("active FD ReadAt after Remove = (%d, %v)", n, err)
	}
	lds.releaseFD(entry1)

	if !entry1.closed {
		t.Fatal("evicted FD was not closed after final releaseFD")
	}

	if _, err := lds.ReadAt(k1, buf, 0); !errors.Is(err, ErrNotFound) {
		t.Fatalf("ReadAt(removed k1) error = %v, want ErrNotFound", err)
	}
}

func TestKeyLockTableNoLeak(t *testing.T) {
	st, err := Open(Options{
		DataDir:     t.TempDir(),
		ChunkSize:   MinChunkSize,
		SyncOnWrite: BoolPtr(false),
	})
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	defer st.Close()

	ls := st.(*localStore)
	ctx := context.Background()

	key, err := st.Put(ctx, bytes.NewReader([]byte("hello world")))
	if err != nil {
		t.Fatalf("Put() error = %v", err)
	}
	if _, err := st.Stat(ctx, key); err != nil {
		t.Fatalf("Stat() error = %v", err)
	}
	if _, err := st.ReadAt(ctx, key, make([]byte, 5), 0); err != nil {
		t.Fatalf("ReadAt() error = %v", err)
	}
	if err := st.Delete(ctx, key); err != nil {
		t.Fatalf("Delete() error = %v", err)
	}

	deadline := time.Now().Add(time.Second)
	for ls.keyLocks.len() != 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if got := ls.keyLocks.len(); got != 0 {
		t.Fatalf("keyLocks leaked %d entries, want 0", got)
	}
}

func TestPutCleansLocalFileWhenMetadataCommitFails(t *testing.T) {
	dir := t.TempDir()
	st, err := Open(Options{
		DataDir:     dir,
		ChunkSize:   MinChunkSize,
		SyncOnWrite: BoolPtr(false),
	})
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	defer st.Close()

	ls := st.(*localStore)
	if _, err := ls.meta.writeDB.ExecContext(context.Background(), "DROP TABLE objects"); err != nil {
		t.Fatalf("DROP TABLE objects error = %v", err)
	}

	if _, err := st.Put(context.Background(), bytes.NewReader(bytes.Repeat([]byte("z"), 4096))); err == nil {
		t.Fatal("Put() succeeded despite missing objects table, want error")
	}

	var leftoverFiles []string
	walkErr := filepath.WalkDir(filepath.Join(dir, "objects"), func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if !d.IsDir() {
			leftoverFiles = append(leftoverFiles, path)
		}
		return nil
	})
	if walkErr != nil {
		t.Fatalf("WalkDir(objects) error = %v", walkErr)
	}
	if len(leftoverFiles) != 0 {
		t.Fatalf("Put left orphan local files after metadata commit failure: %v", leftoverFiles)
	}

	tmpEntries, err := os.ReadDir(filepath.Join(dir, "tmp"))
	if err != nil {
		t.Fatalf("ReadDir(tmp) error = %v", err)
	}
	if len(tmpEntries) != 0 {
		t.Fatalf("Put left temp files after metadata commit failure: %d", len(tmpEntries))
	}
}

func TestMetadataStoreNilContext(t *testing.T) {
	ms, err := openMetadataStore(filepath.Join(t.TempDir(), "meta.db"))
	if err != nil {
		t.Fatalf("openMetadataStore() error = %v", err)
	}
	defer ms.Close()

	bm1, err := newFullChunkBitmap(1024, MinChunkSize)
	if err != nil {
		t.Fatalf("newFullChunkBitmap() error = %v", err)
	}
	rec1 := objectRecord{
		Key:       "nil-ctx-put",
		Size:      1024,
		ChunkSize: MinChunkSize,
		Bitmap:    bm1,
	}
	if err := ms.PutNew(nil, rec1); err != nil {
		t.Fatalf("PutNew(nil) error = %v", err)
	}
	if _, err := ms.Get(nil, rec1.Key); err != nil {
		t.Fatalf("Get(nil) error = %v", err)
	}

	bm2, err := newEmptyChunkBitmap(MinChunkSize, MinChunkSize)
	if err != nil {
		t.Fatalf("newEmptyChunkBitmap() error = %v", err)
	}
	rec2 := objectRecord{
		Key:       "nil-ctx-insert",
		Size:      MinChunkSize,
		ChunkSize: MinChunkSize,
		HasRemote: true,
		Bitmap:    bm2,
	}
	if _, err := ms.InsertIfAbsent(nil, rec2); err != nil {
		t.Fatalf("InsertIfAbsent(nil) error = %v", err)
	}
	updated, err := ms.MarkChunkCached(nil, rec2.Key, 0)
	if err != nil {
		t.Fatalf("MarkChunkCached(nil) error = %v", err)
	}
	if !updated.Bitmap.IsFull() {
		t.Fatalf("MarkChunkCached(nil) did not mark chunk 0")
	}
	if err := ms.Delete(nil, rec1.Key); err != nil {
		t.Fatalf("Delete(nil) error = %v", err)
	}
}

func TestMetaCacheMergePreservesSealedAndMonotonicSize(t *testing.T) {
	cache := newMetaCache(16)
	key := ObjectKey("merge-monotonic-key")

	bm100, err := newFullChunkBitmap(100, MinChunkSize)
	if err != nil {
		t.Fatal(err)
	}
	bm200, err := newFullChunkBitmap(200, MinChunkSize)
	if err != nil {
		t.Fatal(err)
	}

	cache.put(objectRecord{
		Key:         key,
		Size:        200,
		ChunkSize:   MinChunkSize,
		Sealed:      false,
		Bitmap:      bm200,
		CachedBytes: 200,
	})
	cache.merge(objectRecord{
		Key:         key,
		Size:        100,
		ChunkSize:   MinChunkSize,
		Sealed:      false,
		Bitmap:      bm100,
		CachedBytes: 100,
	})
	got, ok := cache.get(key)
	if !ok || got.Size != 200 || got.Sealed {
		t.Fatalf("after stale unsealed merge: ok=%v rec=%+v, want size=200 sealed=false", ok, got)
	}

	cache.merge(objectRecord{
		Key:         key,
		Size:        200,
		ChunkSize:   MinChunkSize,
		SHA256:      "sealed-sha",
		Sealed:      true,
		Bitmap:      bm200,
		CachedBytes: 200,
	})
	got, ok = cache.get(key)
	if !ok || !got.Sealed || got.SHA256 != "sealed-sha" {
		t.Fatalf("after sealed upgrade merge: ok=%v rec=%+v, want sealed=true", ok, got)
	}

	cache.merge(objectRecord{
		Key:         key,
		Size:        200,
		ChunkSize:   MinChunkSize,
		Sealed:      false,
		Bitmap:      bm200,
		CachedBytes: 200,
	})
	got, ok = cache.get(key)
	if !ok || !got.Sealed || got.SHA256 != "sealed-sha" {
		t.Fatalf("after stale unsealed merge over sealed: ok=%v rec=%+v, want sealed=true", ok, got)
	}
}

func TestKeyLockTableNoLeakAppendableLifecycle(t *testing.T) {
	st, err := Open(Options{
		DataDir:     t.TempDir(),
		ChunkSize:   MinChunkSize,
		SyncOnWrite: BoolPtr(false),
	})
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	defer st.Close()

	ls := st.(*localStore)
	ctx := context.Background()

	key, err := st.CreateAppendable(ctx)
	if err != nil {
		t.Fatalf("CreateAppendable() error = %v", err)
	}
	if _, err := st.Append(ctx, key, []byte("hello")); err != nil {
		t.Fatalf("Append() error = %v", err)
	}
	if _, err := st.Seal(ctx, key); err != nil {
		t.Fatalf("Seal() error = %v", err)
	}
	if err := st.Delete(ctx, key); err != nil {
		t.Fatalf("Delete() error = %v", err)
	}

	if got := ls.keyLocks.len(); got != 0 {
		t.Fatalf("keyLocks leaked %d entries, want 0", got)
	}
}

func TestAppendAndConcurrentReadUnderCacheEviction(t *testing.T) {
	st, err := Open(Options{
		DataDir:     t.TempDir(),
		ChunkSize:   MinChunkSize,
		SyncOnWrite: BoolPtr(false),
	})
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	defer st.Close()

	ls := st.(*localStore)
	ctx := context.Background()

	key, err := st.CreateAppendable(ctx)
	if err != nil {
		t.Fatalf("CreateAppendable() error = %v", err)
	}

	const chunks = 48
	const chunkSize = 2048
	expected := make([]byte, chunks*chunkSize)
	for i := range expected {
		expected[i] = byte((i*17 + i/131 + 5) & 0xff)
	}

	done := make(chan struct{})
	var (
		wg       sync.WaitGroup
		errMu    sync.Mutex
		firstErr error
	)
	recordErr := func(e error) {
		errMu.Lock()
		if firstErr == nil {
			firstErr = e
		}
		errMu.Unlock()
	}

	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-done:
				return
			default:
				ls.cache.clear()
				time.Sleep(time.Millisecond)
			}
		}
	}()

	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			buf := make([]byte, 4096)
			for {
				select {
				case <-done:
					return
				default:
					meta, err := st.Stat(ctx, key)
					if err != nil {
						recordErr(err)
						return
					}
					if meta.Size == 0 {
						continue
					}
					off := max(int64(0), meta.Size-int64(len(buf)))
					n, err := st.ReadAt(ctx, key, buf, off)
					if err != nil && !errors.Is(err, io.EOF) {
						recordErr(err)
						return
					}
					if n > 0 && !bytes.Equal(buf[:n], expected[off:off+int64(n)]) {
						recordErr(errors.New("mismatched bytes during cache eviction"))
						return
					}
				}
			}
		}()
	}

	var wantOff int64
	for i := range chunks {
		part := expected[i*chunkSize : (i+1)*chunkSize]
		off, err := st.Append(ctx, key, part)
		if err != nil {
			close(done)
			wg.Wait()
			t.Fatalf("Append(%d) error = %v", i, err)
		}
		if off != wantOff {
			close(done)
			wg.Wait()
			t.Fatalf("Append(%d) off = %d, want %d", i, off, wantOff)
		}
		wantOff += int64(len(part))
	}

	close(done)
	wg.Wait()

	if firstErr != nil {
		t.Fatalf("concurrent reader failed: %v", firstErr)
	}

	meta, err := st.Seal(ctx, key)
	if err != nil {
		t.Fatalf("Seal() error = %v", err)
	}
	if meta.Size != int64(len(expected)) || !meta.Sealed {
		t.Fatalf("Seal() = %+v, want size=%d sealed=true", meta, len(expected))
	}
}
