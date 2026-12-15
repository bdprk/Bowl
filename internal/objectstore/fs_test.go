package objectstore_test

import (
	"archive/zip"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math"
	"sync"
	"sync/atomic"
	"testing"
	"testing/iotest"

	"github.com/starsrc/bowl/internal/objectstore"
	"github.com/starsrc/bowl/internal/objectstore/mem"
)

type fsOnlyWrapper struct {
	inner objectstore.FS
}

func (w fsOnlyWrapper) Open(ctx context.Context, key objectstore.ObjectKey) (objectstore.Object, error) {
	return w.inner.Open(ctx, key)
}

type trackingStore struct {
	objectstore.Store
	openCalls   atomic.Int64
	statCalls   atomic.Int64
	readAtCalls atomic.Int64
}

func (s *trackingStore) Open(ctx context.Context, key objectstore.ObjectKey) (objectstore.Object, error) {
	s.openCalls.Add(1)
	return s.Store.Open(ctx, key)
}

func (s *trackingStore) Stat(ctx context.Context, key objectstore.ObjectKey) (objectstore.ObjectMeta, error) {
	s.statCalls.Add(1)
	return s.Store.Stat(ctx, key)
}

func (s *trackingStore) ReadAt(ctx context.Context, key objectstore.ObjectKey, dst []byte, off int64) (int, error) {
	s.readAtCalls.Add(1)
	return s.Store.ReadAt(ctx, key, dst, off)
}

func TestOpenObjectReadSeekStatClose(t *testing.T) {
	ctx := context.Background()
	chunkSize := int64(objectstore.MinChunkSize)
	data := makePattern(int(3*chunkSize+1234), 0x41)
	key := objectstore.ObjectKey("open-object-multi-chunk")

	remote := mem.New()
	digest := seedRemoteObject(t, remote, key, data)
	remote.ResetStats()

	store := openTestStore(t, objectstore.Options{
		Remote:    remote,
		ChunkSize: chunkSize,
	})

	if _, err := store.Open(ctx, "missing-object"); !errors.Is(err, objectstore.ErrNotFound) {
		t.Fatalf("Open(missing) error = %v, want ErrNotFound", err)
	}
	if _, err := store.Open(ctx, "../invalid"); !errors.Is(err, objectstore.ErrInvalidInput) {
		t.Fatalf("Open(invalid) error = %v, want ErrInvalidInput", err)
	}

	remote.ResetStats()
	obj, err := store.Open(ctx, key)
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}

	stats := remote.Stats()
	if stats.HeadCalls != 1 || stats.GetRangeCalls != 0 {
		t.Fatalf("Open() remote stats = %+v, want HeadCalls=1 GetRangeCalls=0", stats)
	}

	meta, err := obj.Stat()
	if err != nil {
		t.Fatalf("obj.Stat() error = %v", err)
	}
	if meta.Key != key || meta.Size != int64(len(data)) || meta.SHA256 != digest || meta.CacheState != objectstore.CacheNone || meta.LocalCachedBytes != 0 {
		t.Fatalf("obj.Stat() = %+v, want key=%q size=%d sha256=%q CacheNone/0", meta, key, len(data), digest)
	}

	if n, err := obj.Read(nil); n != 0 || err != nil {
		t.Fatalf("Read(nil) = (%d, %v), want (0, nil)", n, err)
	}
	if n, err := obj.Read([]byte{}); n != 0 || err != nil {
		t.Fatalf("Read(empty) = (%d, %v), want (0, nil)", n, err)
	}

	var got bytes.Buffer
	stepSizes := []int{10000, 70000, 33333, 65536, 4096}
	for i := 0; ; i++ {
		buf := make([]byte, stepSizes[i%len(stepSizes)])
		n, err := obj.Read(buf)
		if n > 0 {
			got.Write(buf[:n])
		}
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatalf("Read() step %d error = %v", i, err)
		}
	}
	if !bytes.Equal(got.Bytes(), data) {
		t.Fatalf("sequential Read mismatch: got %d bytes, want %d", got.Len(), len(data))
	}

	if n, err := obj.Read(make([]byte, 16)); n != 0 || err != io.EOF {
		t.Fatalf("Read at EOF = (%d, %v), want (0, io.EOF)", n, err)
	}

	if _, err := obj.Seek(0, io.SeekStart); err != nil {
		t.Fatalf("Seek(0) before TestReader error = %v", err)
	}
	if err := iotest.TestReader(obj, data); err != nil {
		t.Fatalf("iotest.TestReader(obj) error = %v", err)
	}

	emptyKey, err := store.Put(ctx, bytes.NewReader(nil))
	if err != nil {
		t.Fatalf("Put(empty) error = %v", err)
	}
	emptyObj, err := store.Open(ctx, emptyKey)
	if err != nil {
		t.Fatalf("Open(empty) error = %v", err)
	}
	if err := iotest.TestReader(emptyObj, nil); err != nil {
		t.Fatalf("iotest.TestReader(emptyObj) error = %v", err)
	}
	_ = emptyObj.Close()

	meta, err = obj.Stat()
	if err != nil {
		t.Fatalf("obj.Stat() after full read error = %v", err)
	}
	if meta.CacheState != objectstore.CacheFull || meta.LocalCachedBytes != int64(len(data)) {
		t.Fatalf("obj.Stat() after full read = %+v, want CacheFull/%d", meta, len(data))
	}

	pos, err := obj.Seek(0, io.SeekStart)
	if err != nil || pos != 0 {
		t.Fatalf("Seek(0, SeekStart) = (%d, %v), want (0, nil)", pos, err)
	}
	headBuf := make([]byte, 128)
	if n, err := io.ReadFull(obj, headBuf); err != nil || n != 128 || !bytes.Equal(headBuf, data[:128]) {
		t.Fatalf("ReadFull after SeekStart = (%d, %v), match=%v", n, err, bytes.Equal(headBuf, data[:128]))
	}

	pos, err = obj.Seek(1000, io.SeekCurrent)
	if err != nil || pos != 1128 {
		t.Fatalf("Seek(1000, SeekCurrent) = (%d, %v), want (1128, nil)", pos, err)
	}
	midBuf := make([]byte, 256)
	if n, err := io.ReadFull(obj, midBuf); err != nil || n != 256 || !bytes.Equal(midBuf, data[1128:1128+256]) {
		t.Fatalf("ReadFull after SeekCurrent = (%d, %v), match=%v", n, err, bytes.Equal(midBuf, data[1128:1128+256]))
	}

	pos, err = obj.Seek(-128, io.SeekCurrent)
	if err != nil || pos != 1256 {
		t.Fatalf("Seek(-128, SeekCurrent) = (%d, %v), want (1256, nil)", pos, err)
	}

	pos, err = obj.Seek(-64, io.SeekEnd)
	if err != nil || pos != int64(len(data)-64) {
		t.Fatalf("Seek(-64, SeekEnd) = (%d, %v), want (%d, nil)", pos, err, len(data)-64)
	}
	tailBuf := make([]byte, 64)
	if n, err := io.ReadFull(obj, tailBuf); err != nil || n != 64 || !bytes.Equal(tailBuf, data[len(data)-64:]) {
		t.Fatalf("ReadFull after SeekEnd = (%d, %v), match=%v", n, err, bytes.Equal(tailBuf, data[len(data)-64:]))
	}

	pos, err = obj.Seek(int64(len(data)+500), io.SeekStart)
	if err != nil || pos != int64(len(data)+500) {
		t.Fatalf("Seek past EOF = (%d, %v), want (%d, nil)", pos, err, len(data)+500)
	}
	if n, err := obj.Read(make([]byte, 8)); n != 0 || err != io.EOF {
		t.Fatalf("Read past EOF = (%d, %v), want (0, io.EOF)", n, err)
	}

	pos, err = obj.Seek(50, io.SeekStart)
	if err != nil || pos != 50 {
		t.Fatalf("Seek(50, SeekStart) = (%d, %v), want (50, nil)", pos, err)
	}
	if _, err := obj.Seek(-1, io.SeekStart); !errors.Is(err, objectstore.ErrOutOfRange) {
		t.Fatalf("Seek(-1, SeekStart) error = %v, want ErrOutOfRange", err)
	}
	if _, err := obj.Seek(-51, io.SeekCurrent); !errors.Is(err, objectstore.ErrOutOfRange) {
		t.Fatalf("Seek(-51, SeekCurrent) error = %v, want ErrOutOfRange", err)
	}
	if _, err := obj.Seek(-int64(len(data))-1, io.SeekEnd); !errors.Is(err, objectstore.ErrOutOfRange) {
		t.Fatalf("Seek(-size-1, SeekEnd) error = %v, want ErrOutOfRange", err)
	}
	if _, err := obj.Seek(math.MaxInt64, io.SeekCurrent); !errors.Is(err, objectstore.ErrOutOfRange) {
		t.Fatalf("Seek(MaxInt64, SeekCurrent) error = %v, want ErrOutOfRange", err)
	}
	if _, err := obj.Seek(math.MaxInt64, io.SeekEnd); !errors.Is(err, objectstore.ErrOutOfRange) {
		t.Fatalf("Seek(MaxInt64, SeekEnd) error = %v, want ErrOutOfRange", err)
	}
	if _, err := obj.Seek(0, 99); !errors.Is(err, objectstore.ErrInvalidInput) {
		t.Fatalf("Seek(0, 99) error = %v, want ErrInvalidInput", err)
	}

	cur, err := obj.Seek(0, io.SeekCurrent)
	if err != nil || cur != 50 {
		t.Fatalf("cursor mutated after failed Seeks: got (%d, %v), want (50, nil)", cur, err)
	}

	if err := obj.Close(); err != nil {
		t.Fatalf("first Close() error = %v", err)
	}
	if err := obj.Close(); err != nil {
		t.Fatalf("second Close() error = %v", err)
	}

	if _, err := obj.Stat(); !errors.Is(err, objectstore.ErrClosed) {
		t.Fatalf("Stat() after Close = %v, want ErrClosed", err)
	}
	if _, err := obj.Read(make([]byte, 8)); !errors.Is(err, objectstore.ErrClosed) {
		t.Fatalf("Read() after Close = %v, want ErrClosed", err)
	}
	if _, err := obj.ReadAt(make([]byte, 8), 0); !errors.Is(err, objectstore.ErrClosed) {
		t.Fatalf("ReadAt() after Close = %v, want ErrClosed", err)
	}
	if _, err := obj.Seek(0, io.SeekStart); !errors.Is(err, objectstore.ErrClosed) {
		t.Fatalf("Seek() after Close = %v, want ErrClosed", err)
	}

	nilCtxObj, err := store.Open(nil, key)
	if err != nil {
		t.Fatalf("Open(nil, key) error = %v", err)
	}
	defer nilCtxObj.Close()
	if err := store.Close(); err != nil {
		t.Fatalf("store.Close() error = %v", err)
	}
	if _, err := nilCtxObj.Seek(0, io.SeekStart); !errors.Is(err, objectstore.ErrClosed) {
		t.Fatalf("Seek() after store.Close() = %v, want ErrClosed", err)
	}
}

func TestOpenObjectConcurrentReadAtWithReadAndSeek(t *testing.T) {
	ctx := context.Background()
	chunkSize := int64(objectstore.MinChunkSize)
	data := makePattern(int(4*chunkSize+511), 0x7c)
	key := objectstore.ObjectKey("concurrent-readat-read-seek")

	remote := mem.New()
	seedRemoteObject(t, remote, key, data)

	store := openTestStore(t, objectstore.Options{
		Remote:    remote,
		ChunkSize: chunkSize,
	})

	obj, err := store.Open(ctx, key)
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	defer obj.Close()

	var wg sync.WaitGroup
	errCh := make(chan error, 16)

	for g := range 6 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := range 40 {
				off := int64((id*9973 + i*16381) % len(data))
				length := 4096
				if int(off)+length > len(data) {
					length = len(data) - int(off)
				}
				buf := make([]byte, length)
				n, err := obj.ReadAt(buf, off)
				if err != nil && !errors.Is(err, io.EOF) {
					errCh <- fmt.Errorf("ReadAt(off=%d len=%d) error: %w", off, length, err)
					return
				}
				if n != length || !bytes.Equal(buf[:n], data[off:off+int64(length)]) {
					errCh <- fmt.Errorf("ReadAt(off=%d len=%d) data mismatch (n=%d)", off, length, n)
					return
				}
			}
		}(g)
	}

	wg.Add(1)
	go func() {
		defer wg.Done()
		offsets := []int64{0, chunkSize - 500, 2*chunkSize + 77, int64(len(data)) - 1024, 12345}
		for round := range 5 {
			start := offsets[round%len(offsets)]
			pos, err := obj.Seek(start, io.SeekStart)
			if err != nil || pos != start {
				errCh <- fmt.Errorf("Seek(%d) = (%d, %v)", start, pos, err)
				return
			}
			expectedPos := start
			for step := range 8 {
				if expectedPos >= int64(len(data)) {
					break
				}
				buf := make([]byte, 3000+step*257)
				n, err := obj.Read(buf)
				if err != nil && err != io.EOF {
					errCh <- fmt.Errorf("Read at %d error: %w", expectedPos, err)
					return
				}
				if !bytes.Equal(buf[:n], data[expectedPos:expectedPos+int64(n)]) {
					errCh <- fmt.Errorf("sequential Read corrupted at offset %d", expectedPos)
					return
				}
				expectedPos += int64(n)
				cur, err := obj.Seek(0, io.SeekCurrent)
				if err != nil || cur != expectedPos {
					errCh <- fmt.Errorf("cursor drifted: got (%d, %v), want %d", cur, err, expectedPos)
					return
				}
			}
		}
	}()

	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
}

func TestOpenObjectContextCancellationAbortsColdRead(t *testing.T) {
	chunkSize := int64(objectstore.MinChunkSize)
	data := makePattern(int(2*chunkSize+100), 0x33)
	key := objectstore.ObjectKey("cold-read-cancel")

	remote := mem.New()
	seedRemoteObject(t, remote, key, data)

	entered := make(chan struct{}, 1)
	remote.OnGetRange = func(ctx context.Context, _ string, _, _ int64) error {
		select {
		case entered <- struct{}{}:
		default:
		}
		<-ctx.Done()
		return ctx.Err()
	}

	store := openTestStore(t, objectstore.Options{
		Remote:    remote,
		ChunkSize: chunkSize,
	})

	openCtx, cancel := context.WithCancel(context.Background())
	obj, err := store.Open(openCtx, key)
	if err != nil {
		cancel()
		t.Fatalf("Open() error = %v", err)
	}
	defer obj.Close()

	go func() {
		<-entered
		cancel()
	}()

	if _, err := obj.Read(make([]byte, 1024)); !errors.Is(err, context.Canceled) {
		t.Fatalf("obj.Read() after cancel = %v, want context.Canceled", err)
	}
	if _, err := obj.ReadAt(make([]byte, 1024), chunkSize); !errors.Is(err, context.Canceled) {
		t.Fatalf("obj.ReadAt() after cancel = %v, want context.Canceled", err)
	}
}

func TestPackageHelpersFastPathAndFallback(t *testing.T) {
	ctx := context.Background()
	chunkSize := int64(objectstore.MinChunkSize)
	multiData := makePattern(int(2*chunkSize+777), 0x55)

	store := openTestStore(t, objectstore.Options{
		ChunkSize: chunkSize,
	})

	multiKey, err := store.Put(ctx, bytes.NewReader(multiData))
	if err != nil {
		t.Fatalf("Put(multi) error = %v", err)
	}
	emptyKey, err := store.Put(ctx, bytes.NewReader(nil))
	if err != nil {
		t.Fatalf("Put(empty) error = %v", err)
	}

	if _, err := objectstore.Stat(ctx, nil, multiKey); !errors.Is(err, objectstore.ErrInvalidInput) {
		t.Fatalf("Stat(nil fsys) = %v, want ErrInvalidInput", err)
	}
	if _, err := objectstore.ReadAt(ctx, nil, multiKey, make([]byte, 4), 0); !errors.Is(err, objectstore.ErrInvalidInput) {
		t.Fatalf("ReadAt(nil fsys) = %v, want ErrInvalidInput", err)
	}
	if _, err := objectstore.ReadAll(ctx, nil, multiKey); !errors.Is(err, objectstore.ErrInvalidInput) {
		t.Fatalf("ReadAll(nil fsys) = %v, want ErrInvalidInput", err)
	}

	tracker := &trackingStore{Store: store}
	cases := []struct {
		name     string
		fsys     objectstore.FS
		fastPath bool
	}{
		{name: "fast-path-store", fsys: tracker, fastPath: true},
		{name: "fallback-fs-only", fsys: fsOnlyWrapper{inner: store}, fastPath: false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tracker.openCalls.Store(0)
			tracker.statCalls.Store(0)
			tracker.readAtCalls.Store(0)

			meta, err := objectstore.Stat(ctx, tc.fsys, multiKey)
			if err != nil {
				t.Fatalf("Stat(multi) error = %v", err)
			}
			if meta.Key != multiKey || meta.Size != int64(len(multiData)) {
				t.Fatalf("Stat(multi) = %+v", meta)
			}

			emptyMeta, err := objectstore.Stat(nil, tc.fsys, emptyKey)
			if err != nil {
				t.Fatalf("Stat(empty, nil ctx) error = %v", err)
			}
			if emptyMeta.Size != 0 {
				t.Fatalf("Stat(empty).Size = %d, want 0", emptyMeta.Size)
			}

			mid := make([]byte, 5000)
			n, err := objectstore.ReadAt(ctx, tc.fsys, multiKey, mid, chunkSize-1000)
			if err != nil || n != len(mid) || !bytes.Equal(mid, multiData[chunkSize-1000:chunkSize+4000]) {
				t.Fatalf("ReadAt(mid) = (%d, %v), match=%v", n, err, bytes.Equal(mid, multiData[chunkSize-1000:chunkSize+4000]))
			}

			tail := make([]byte, 100)
			n, err = objectstore.ReadAt(ctx, tc.fsys, multiKey, tail, int64(len(multiData)-40))
			if err != io.EOF || n != 40 || !bytes.Equal(tail[:n], multiData[len(multiData)-40:]) {
				t.Fatalf("ReadAt(tail) = (%d, %v), want (40, io.EOF)", n, err)
			}

			if n, err := objectstore.ReadAt(ctx, tc.fsys, multiKey, make([]byte, 8), int64(len(multiData))); n != 0 || err != io.EOF {
				t.Fatalf("ReadAt(EOF) = (%d, %v), want (0, io.EOF)", n, err)
			}
			if _, err := objectstore.ReadAt(ctx, tc.fsys, multiKey, make([]byte, 8), -1); !errors.Is(err, objectstore.ErrOutOfRange) {
				t.Fatalf("ReadAt(-1) error = %v, want ErrOutOfRange", err)
			}

			allMulti, err := objectstore.ReadAll(ctx, tc.fsys, multiKey)
			if err != nil || !bytes.Equal(allMulti, multiData) {
				t.Fatalf("ReadAll(multi) len=%d err=%v, want len=%d", len(allMulti), err, len(multiData))
			}

			allEmpty, err := objectstore.ReadAll(nil, tc.fsys, emptyKey)
			if err != nil || allEmpty == nil || len(allEmpty) != 0 {
				t.Fatalf("ReadAll(empty) = (%#v, %v), want empty non-nil slice", allEmpty, err)
			}

			if _, err := objectstore.Stat(ctx, tc.fsys, "no-such-key"); !errors.Is(err, objectstore.ErrNotFound) {
				t.Fatalf("Stat(missing) = %v, want ErrNotFound", err)
			}
			if _, err := objectstore.ReadAt(ctx, tc.fsys, "no-such-key", make([]byte, 4), 0); !errors.Is(err, objectstore.ErrNotFound) {
				t.Fatalf("ReadAt(missing) = %v, want ErrNotFound", err)
			}
			if _, err := objectstore.ReadAll(ctx, tc.fsys, "no-such-key"); !errors.Is(err, objectstore.ErrNotFound) {
				t.Fatalf("ReadAll(missing) = %v, want ErrNotFound", err)
			}

			if tc.fastPath {
				if tracker.openCalls.Load() != 0 {
					t.Fatalf("fast path unexpectedly called Open %d times", tracker.openCalls.Load())
				}
				if tracker.statCalls.Load() == 0 || tracker.readAtCalls.Load() == 0 {
					t.Fatalf("fast path expected Stat/ReadAt calls, got stat=%d readAt=%d", tracker.statCalls.Load(), tracker.readAtCalls.Load())
				}
			}
		})
	}
}

func TestAsFSAdapterAndStdlibInterop(t *testing.T) {
	ctx := context.Background()
	chunkSize := int64(objectstore.MinChunkSize)
	data := makePattern(int(2*chunkSize+4321), 0x19)

	remote := mem.New()
	key := objectstore.ObjectKey("asfs-remote-object")
	digest := seedRemoteObject(t, remote, key, data)

	store := openTestStore(t, objectstore.Options{
		Remote:    remote,
		ChunkSize: chunkSize,
	})
	emptyKey, err := store.Put(ctx, bytes.NewReader(nil))
	if err != nil {
		t.Fatalf("Put(empty) error = %v", err)
	}

	fsys := objectstore.AsFS(ctx, store)

	info, err := fs.Stat(fsys, string(key))
	if err != nil {
		t.Fatalf("fs.Stat() error = %v", err)
	}
	if info.Name() != string(key) {
		t.Fatalf("info.Name() = %q, want %q", info.Name(), key)
	}
	if info.Size() != int64(len(data)) {
		t.Fatalf("info.Size() = %d, want %d", info.Size(), len(data))
	}
	if info.Mode() != fs.FileMode(0o444) {
		t.Fatalf("info.Mode() = %v, want 0444", info.Mode())
	}
	if !info.ModTime().IsZero() {
		t.Fatalf("info.ModTime() = %v, want zero time", info.ModTime())
	}
	if info.IsDir() {
		t.Fatalf("info.IsDir() = true, want false")
	}
	sysMeta, ok := info.Sys().(objectstore.ObjectMeta)
	if !ok {
		t.Fatalf("info.Sys() type = %T, want objectstore.ObjectMeta", info.Sys())
	}
	if sysMeta.Key != key || sysMeta.Size != int64(len(data)) || sysMeta.SHA256 != digest {
		t.Fatalf("info.Sys() = %+v, want key=%q size=%d sha256=%q", sysMeta, key, len(data), digest)
	}

	gotBytes, err := fs.ReadFile(fsys, string(key))
	if err != nil || !bytes.Equal(gotBytes, data) {
		t.Fatalf("fs.ReadFile() len=%d err=%v, want len=%d", len(gotBytes), err, len(data))
	}

	gotEmpty, err := fs.ReadFile(objectstore.AsFS(nil, fsOnlyWrapper{inner: store}), string(emptyKey))
	if err != nil || len(gotEmpty) != 0 {
		t.Fatalf("fs.ReadFile(empty, fallback) = (%d bytes, %v), want (0, nil)", len(gotEmpty), err)
	}

	f, err := fsys.Open(string(key))
	if err != nil {
		t.Fatalf("fsys.Open() error = %v", err)
	}
	fInfo, err := f.Stat()
	if err != nil || fInfo.Size() != int64(len(data)) {
		t.Fatalf("f.Stat() = (%v, %v)", fInfo, err)
	}

	ra, ok := f.(io.ReaderAt)
	if !ok {
		t.Fatalf("fs.File does not implement io.ReaderAt")
	}
	sk, ok := f.(io.Seeker)
	if !ok {
		t.Fatalf("fs.File does not implement io.Seeker")
	}

	sec := io.NewSectionReader(ra, chunkSize-250, 1000)
	secData, err := io.ReadAll(sec)
	if err != nil || !bytes.Equal(secData, data[chunkSize-250:chunkSize+750]) {
		t.Fatalf("SectionReader len=%d err=%v, match=%v", len(secData), err, bytes.Equal(secData, data[chunkSize-250:chunkSize+750]))
	}

	if pos, err := sk.Seek(100, io.SeekStart); err != nil || pos != 100 {
		t.Fatalf("sk.Seek(100) = (%d, %v)", pos, err)
	}
	seqBuf := make([]byte, 200)
	if _, err := io.ReadFull(f, seqBuf); err != nil || !bytes.Equal(seqBuf, data[100:300]) {
		t.Fatalf("ReadFull after Seek error = %v", err)
	}

	if _, err := sk.Seek(-1, io.SeekStart); !errors.Is(err, objectstore.ErrOutOfRange) {
		t.Fatalf("sk.Seek(-1) error = %v, want ErrOutOfRange", err)
	}
	if _, err := sk.Seek(0, 42); !errors.Is(err, fs.ErrInvalid) || !errors.Is(err, objectstore.ErrInvalidInput) {
		t.Fatalf("sk.Seek(invalid whence) error = %v, want fs.ErrInvalid and ErrInvalidInput", err)
	}

	if err := f.Close(); err != nil {
		t.Fatalf("f.Close() error = %v", err)
	}

	for _, check := range []struct {
		name string
		err  error
	}{
		{"Stat", func() error { _, err := f.Stat(); return err }()},
		{"Read", func() error { _, err := f.Read(make([]byte, 4)); return err }()},
		{"ReadAt", func() error { _, err := ra.ReadAt(make([]byte, 4), 0); return err }()},
		{"Seek", func() error { _, err := sk.Seek(0, io.SeekStart); return err }()},
	} {
		var pe *fs.PathError
		if !errors.As(check.err, &pe) || !errors.Is(check.err, fs.ErrClosed) || !errors.Is(check.err, objectstore.ErrClosed) {
			t.Fatalf("closed fs.File.%s error = %v, want *fs.PathError wrapping fs.ErrClosed and ErrClosed", check.name, check.err)
		}
	}

	for _, op := range []struct {
		name string
		fn   func(string) error
	}{
		{"Open", func(name string) error { _, err := fsys.Open(name); return err }},
		{"Stat", func(name string) error { _, err := fs.Stat(fsys, name); return err }},
		{"ReadFile", func(name string) error { _, err := fs.ReadFile(fsys, name); return err }},
	} {
		err := op.fn("does-not-exist")
		var pe *fs.PathError
		if !errors.As(err, &pe) || !errors.Is(err, fs.ErrNotExist) || !errors.Is(err, objectstore.ErrNotFound) {
			t.Fatalf("%s(missing) error = %v, want *fs.PathError wrapping fs.ErrNotExist and ErrNotFound", op.name, err)
		}

		for _, badPath := range []string{"", "../x", ".", "..", "a/b", "/abs", "has space"} {
			err := op.fn(badPath)
			var pe *fs.PathError
			if !errors.As(err, &pe) || !errors.Is(err, fs.ErrInvalid) || !errors.Is(err, objectstore.ErrInvalidInput) {
				t.Fatalf("%s(%q) error = %v, want *fs.PathError wrapping fs.ErrInvalid and ErrInvalidInput", op.name, badPath, err)
			}
		}
	}

	nilFS := objectstore.AsFS(ctx, nil)
	if _, err := nilFS.Open("valid-key"); !errors.Is(err, fs.ErrInvalid) || !errors.Is(err, objectstore.ErrInvalidInput) {
		t.Fatalf("AsFS(nil).Open() = %v, want fs.ErrInvalid and ErrInvalidInput", err)
	}
	if _, err := fs.Stat(nilFS, "valid-key"); !errors.Is(err, fs.ErrInvalid) || !errors.Is(err, objectstore.ErrInvalidInput) {
		t.Fatalf("AsFS(nil).Stat() = %v, want fs.ErrInvalid and ErrInvalidInput", err)
	}
	if _, err := fs.ReadFile(nilFS, "valid-key"); !errors.Is(err, fs.ErrInvalid) || !errors.Is(err, objectstore.ErrInvalidInput) {
		t.Fatalf("AsFS(nil).ReadFile() = %v, want fs.ErrInvalid and ErrInvalidInput", err)
	}

	zipEntries := map[string][]byte{
		"alpha.bin": makePattern(int(chunkSize+1234), 0x11),
		"beta.bin":  makePattern(int(chunkSize+2345), 0x22),
		"gamma.txt": []byte("hello from lazy-read archive/zip over objectstore.AsFS"),
	}
	var zipBuf bytes.Buffer
	zw := zip.NewWriter(&zipBuf)
	for _, name := range []string{"alpha.bin", "beta.bin", "gamma.txt"} {
		w, err := zw.CreateHeader(&zip.FileHeader{
			Name:   name,
			Method: zip.Store,
		})
		if err != nil {
			t.Fatalf("zip.CreateHeader(%q) error = %v", name, err)
		}
		if _, err := w.Write(zipEntries[name]); err != nil {
			t.Fatalf("zip write %q error = %v", name, err)
		}
	}
	if err := zw.Close(); err != nil {
		t.Fatalf("zip.Close() error = %v", err)
	}

	zipKey := objectstore.ObjectKey("interop-archive.zip")
	seedRemoteObject(t, remote, zipKey, zipBuf.Bytes())
	remote.ResetStats()

	zf, err := fsys.Open(string(zipKey))
	if err != nil {
		t.Fatalf("Open(zip) error = %v", err)
	}
	defer zf.Close()

	zInfo, err := zf.Stat()
	if err != nil {
		t.Fatalf("zf.Stat() error = %v", err)
	}
	zr, err := zip.NewReader(zf.(io.ReaderAt), zInfo.Size())
	if err != nil {
		t.Fatalf("zip.NewReader() error = %v", err)
	}
	if len(zr.File) != len(zipEntries) {
		t.Fatalf("zip entry count = %d, want %d", len(zr.File), len(zipEntries))
	}

	for _, entry := range zr.File {
		if entry.Name != "gamma.txt" {
			continue
		}
		rc, err := entry.Open()
		if err != nil {
			t.Fatalf("entry.Open(%q) error = %v", entry.Name, err)
		}
		got, err := io.ReadAll(rc)
		_ = rc.Close()
		if err != nil || !bytes.Equal(got, zipEntries["gamma.txt"]) {
			t.Fatalf("zip entry %q = (%q, %v), want %q", entry.Name, got, err, zipEntries["gamma.txt"])
		}
	}

	metaAfterTailZip, err := store.Stat(ctx, zipKey)
	if err != nil {
		t.Fatalf("store.Stat(zip) error = %v", err)
	}
	if metaAfterTailZip.CacheState != objectstore.CachePartial {
		t.Fatalf("zip tail read cache state = %s, want PARTIAL", metaAfterTailZip.CacheState)
	}

	for _, entry := range zr.File {
		rc, err := entry.Open()
		if err != nil {
			t.Fatalf("entry.Open(%q) error = %v", entry.Name, err)
		}
		got, err := io.ReadAll(rc)
		_ = rc.Close()
		if err != nil || !bytes.Equal(got, zipEntries[entry.Name]) {
			t.Fatalf("zip entry %q mismatch: len=%d err=%v", entry.Name, len(got), err)
		}
	}

	if err := store.Close(); err != nil {
		t.Fatalf("store.Close() error = %v", err)
	}
	for _, op := range []struct {
		name string
		err  error
	}{
		{"Open", func() error { _, err := fsys.Open(string(key)); return err }()},
		{"Stat", func() error { _, err := fs.Stat(fsys, string(key)); return err }()},
		{"ReadFile", func() error { _, err := fs.ReadFile(fsys, string(key)); return err }()},
	} {
		var pe *fs.PathError
		if !errors.As(op.err, &pe) || !errors.Is(op.err, fs.ErrClosed) || !errors.Is(op.err, objectstore.ErrClosed) {
			t.Fatalf("closed store %s error = %v, want *fs.PathError wrapping fs.ErrClosed and ErrClosed", op.name, op.err)
		}
	}
}
