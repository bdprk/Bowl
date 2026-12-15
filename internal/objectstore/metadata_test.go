package objectstore

import (
	"bytes"
	"context"
	"errors"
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
