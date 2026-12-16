package objectstore_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/starsrc/bowl/internal/objectstore"
	"github.com/starsrc/bowl/internal/objectstore/backend"
	"github.com/starsrc/bowl/internal/objectstore/backend/mem"
)

func makePattern(size int, seed byte) []byte {
	data := make([]byte, size)
	for i := range data {
		data[i] = byte((i*31 + int(seed)*17 + i/257) & 0xff)
	}
	return data
}

func sha256Hex(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func seedRemoteObject(t *testing.T, remote backend.Backend, key objectstore.ObjectKey, data []byte) string {
	t.Helper()
	remoteKey, err := objectstore.RemoteObjectKey(key)
	if err != nil {
		t.Fatalf("RemoteObjectKey(%q) error = %v", key, err)
	}
	digest := sha256Hex(data)
	err = remote.Put(
		context.Background(),
		remoteKey,
		bytes.NewReader(data),
		int64(len(data)),
		map[string]string{backend.MetaSHA256Key: digest},
	)
	if err != nil {
		t.Fatalf("remote.Put(%q) error = %v", remoteKey, err)
	}
	return digest
}

func openTestStore(t *testing.T, opts objectstore.Options) objectstore.Store {
	t.Helper()
	if opts.DataDir == "" {
		opts.DataDir = t.TempDir()
	}
	if opts.ChunkSize == 0 {
		opts.ChunkSize = objectstore.MinChunkSize
	}
	if opts.SyncOnWrite == nil {
		opts.SyncOnWrite = objectstore.BoolPtr(false)
	}
	st, err := objectstore.Open(opts)
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	t.Cleanup(func() {
		_ = st.Close()
	})
	return st
}

type cancelAfterNReader struct {
	data    []byte
	offset  int
	limit   int
	cancel  context.CancelFunc
	onChunk func()
}

func (r *cancelAfterNReader) Read(p []byte) (int, error) {
	if r.offset >= len(r.data) {
		return 0, io.EOF
	}
	step := min(len(p), 8192)
	rem := len(r.data) - r.offset
	if step > rem {
		step = rem
	}
	n := copy(p[:step], r.data[r.offset:r.offset+step])
	r.offset += n
	if r.onChunk != nil {
		r.onChunk()
	}
	if r.cancel != nil && r.offset >= r.limit {
		r.cancel()
		r.cancel = nil
	}
	return n, nil
}

type customRangeBackend struct {
	*mem.Backend
	getRange func(ctx context.Context, key string, offset, length int64) (io.ReadCloser, error)
}

func (b *customRangeBackend) GetRange(ctx context.Context, key string, offset, length int64) (io.ReadCloser, error) {
	if b.getRange != nil {
		return b.getRange(ctx, key, offset, length)
	}
	return b.Backend.GetRange(ctx, key, offset, length)
}

func TestOpenInvalidOptions(t *testing.T) {
	if _, err := objectstore.Open(objectstore.Options{}); !errors.Is(err, objectstore.ErrInvalidInput) {
		t.Fatalf("Open(empty) error = %v, want ErrInvalidInput", err)
	}
	if _, err := objectstore.Open(objectstore.Options{DataDir: t.TempDir(), ChunkSize: 1024}); !errors.Is(err, objectstore.ErrInvalidInput) {
		t.Fatalf("Open(small ChunkSize) error = %v, want ErrInvalidInput", err)
	}
	if _, err := objectstore.Open(objectstore.Options{DataDir: t.TempDir(), MaxObjectSize: 1024}); !errors.Is(err, objectstore.ErrInvalidInput) {
		t.Fatalf("Open(small MaxObjectSize) error = %v, want ErrInvalidInput", err)
	}
	if _, err := objectstore.Open(objectstore.Options{DataDir: t.TempDir(), WriteBufferSize: 1024}); !errors.Is(err, objectstore.ErrInvalidInput) {
		t.Fatalf("Open(small WriteBufferSize) error = %v, want ErrInvalidInput", err)
	}
}

func TestOpenWithSpecialCharsInDataDir(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "bowl store #1")
	st := openTestStore(t, objectstore.Options{DataDir: dir})
	ctx := context.Background()

	payload := makePattern(4096, 7)
	exts, err := st.Put(ctx, bytes.NewReader(payload))
	if err != nil {
		t.Fatalf("Put() error = %v", err)
	}
	if len(exts) != 1 || exts[0].Offset != 0 || exts[0].Length != int64(len(payload)) {
		t.Fatalf("Put() extents = %+v, want single extent [0,%d)", exts, len(payload))
	}
	buf := make([]byte, len(payload))
	n, err := objectstore.ReadExtents(ctx, st, exts, buf, 0)
	if err != nil || n != len(payload) || !bytes.Equal(buf, payload) {
		t.Fatalf("ReadExtents() = (%d, %v), match=%v", n, err, bytes.Equal(buf, payload))
	}
}

func TestPutVariantsAndZeroRemoteCalls(t *testing.T) {
	remote := mem.New()
	dir := t.TempDir()
	st := openTestStore(t, objectstore.Options{
		DataDir:     dir,
		Backend:     remote,
		ChunkSize:   objectstore.MinChunkSize,
		SyncOnWrite: objectstore.BoolPtr(true),
	})
	ctx := context.Background()

	if _, err := st.Put(ctx, nil); !errors.Is(err, objectstore.ErrInvalidInput) {
		t.Fatalf("Put(nil) error = %v, want ErrInvalidInput", err)
	}

	t.Run("zero_byte", func(t *testing.T) {
		exts, err := st.Put(ctx, bytes.NewReader(nil))
		if err != nil || len(exts) != 0 {
			t.Fatalf("Put(zero_byte) = (%+v, %v), want (nil, nil)", exts, err)
		}
		got := make([]byte, 8)
		n, err := objectstore.ReadExtents(ctx, st, exts, got, 0)
		if n != 0 || !errors.Is(err, io.EOF) {
			t.Fatalf("ReadExtents(empty) = (%d, %v), want (0, io.EOF)", n, err)
		}
		n, err = objectstore.ReadExtents(ctx, st, exts, nil, 0)
		if n != 0 || err != nil {
			t.Fatalf("ReadExtents(empty, nil dst) = (%d, %v), want (0, nil)", n, err)
		}
	})

	cases := []struct {
		name string
		data []byte
	}{
		{name: "small", data: makePattern(1234, 1)},
		{name: "exact_one_chunk", data: makePattern(objectstore.MinChunkSize, 2)},
		{name: "multi_chunk_with_tail", data: makePattern(objectstore.MinChunkSize*3+9876, 3)},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			exts, err := st.Put(ctx, bytes.NewReader(tc.data), objectstore.WithNewObject())
			if err != nil {
				t.Fatalf("Put() error = %v", err)
			}
			if len(exts) != 1 || exts[0].Offset != 0 || exts[0].Length != int64(len(tc.data)) {
				t.Fatalf("Put() extents = %+v, want single extent [0,%d)", exts, len(tc.data))
			}
			key := exts[0].Key
			if err := objectstore.ValidateKey(key); err != nil {
				t.Fatalf("Put() returned invalid key %q: %v", key, err)
			}

			meta, err := st.Stat(ctx, key)
			if err != nil {
				t.Fatalf("Stat() error = %v", err)
			}
			if meta.Key != key || meta.Size != int64(len(tc.data)) ||
				meta.CacheState != objectstore.CacheFull || meta.LocalCachedBytes != int64(len(tc.data)) {
				t.Fatalf("Stat(active) = %+v, want size=%d state=FULL", meta, len(tc.data))
			}

			got := make([]byte, len(tc.data))
			n, err := objectstore.ReadExtents(ctx, st, exts, got, 0)
			if err != nil || n != len(tc.data) {
				t.Fatalf("ReadExtents() = (%d, %v), want (%d, nil)", n, err, len(tc.data))
			}
			if !bytes.Equal(got, tc.data) {
				t.Fatal("ReadExtents() payload mismatch")
			}

			if finExts, err := st.Put(ctx, bytes.NewReader(nil), objectstore.WithNewObject()); err != nil || len(finExts) != 0 {
				t.Fatalf("Put(0, WithNewObject) = (%+v, %v), want (nil, nil)", finExts, err)
			}
			finMeta, err := st.Stat(ctx, key)
			if err != nil {
				t.Fatalf("Stat(finalized) error = %v", err)
			}
			wantSHA := sha256Hex(tc.data)
			if finMeta.Size != int64(len(tc.data)) || finMeta.SHA256 != wantSHA ||
				finMeta.CacheState != objectstore.CacheFull || finMeta.LocalCachedBytes != int64(len(tc.data)) {
				t.Fatalf("Stat(finalized) = %+v, want size=%d sha=%s state=FULL", finMeta, len(tc.data), wantSHA)
			}
		})
	}

	stats := remote.Stats()
	if stats.PutCalls != 0 || stats.HeadCalls != 0 || stats.GetRangeCalls != 0 || stats.DeleteCalls != 0 {
		t.Fatalf("Put triggered unexpected remote calls: %+v", stats)
	}
}

func TestPutCancelledLeavesStoreHealthyAndNoTmpDir(t *testing.T) {
	dir := t.TempDir()
	st := openTestStore(t, objectstore.Options{DataDir: dir})

	preCancelled, cancelPre := context.WithCancel(context.Background())
	cancelPre()
	if _, err := st.Put(preCancelled, bytes.NewReader([]byte("hello"))); !errors.Is(err, context.Canceled) {
		t.Fatalf("Put(pre-cancelled) error = %v, want context.Canceled", err)
	}

	midCtx, cancelMid := context.WithCancel(context.Background())
	reader := &cancelAfterNReader{
		data:   makePattern(256*1024, 9),
		limit:  32 * 1024,
		cancel: cancelMid,
	}
	if _, err := st.Put(midCtx, reader); !errors.Is(err, context.Canceled) {
		t.Fatalf("Put(mid-cancelled) error = %v, want context.Canceled", err)
	}

	if _, err := os.Stat(filepath.Join(dir, "tmp")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("unexpected tmp directory exists: err=%v", err)
	}

	payload := makePattern(4096, 10)
	exts, err := st.Put(context.Background(), bytes.NewReader(payload))
	if err != nil {
		t.Fatalf("Put(after cancel) error = %v", err)
	}
	got := make([]byte, len(payload))
	if n, err := objectstore.ReadExtents(context.Background(), st, exts, got, 0); err != nil || n != len(payload) || !bytes.Equal(got, payload) {
		t.Fatalf("ReadExtents(after cancel) = (%d, %v), match=%v", n, err, bytes.Equal(got, payload))
	}
}

func TestStatLocalColdHeadSingleflightAndNotFound(t *testing.T) {
	remote := mem.New()
	st := openTestStore(t, objectstore.Options{
		Backend:   remote,
		ChunkSize: objectstore.MinChunkSize,
	})
	ctx := context.Background()

	if _, err := st.Stat(ctx, "invalid/key"); !errors.Is(err, objectstore.ErrInvalidInput) {
		t.Fatalf("Stat(invalid) error = %v, want ErrInvalidInput", err)
	}
	if _, err := st.Stat(ctx, "missing-object"); !errors.Is(err, objectstore.ErrNotFound) {
		t.Fatalf("Stat(missing) error = %v, want ErrNotFound", err)
	}

	zeroKey := objectstore.ObjectKey("remote-zero-object")
	zeroSHA := seedRemoteObject(t, remote, zeroKey, []byte{})
	remote.ResetStats()

	zeroMeta, err := st.Stat(ctx, zeroKey)
	if err != nil {
		t.Fatalf("Stat(zeroKey) error = %v", err)
	}
	if zeroMeta.Size != 0 || zeroMeta.SHA256 != zeroSHA || zeroMeta.CacheState != objectstore.CacheFull || zeroMeta.LocalCachedBytes != 0 {
		t.Fatalf("Stat(zeroKey) = %+v, want Size=0 CacheFull", zeroMeta)
	}
	if remote.Stats().HeadCalls != 1 {
		t.Fatalf("HeadCalls = %d, want 1", remote.Stats().HeadCalls)
	}

	coldKey := objectstore.ObjectKey("remote-cold-dedup")
	payload := makePattern(objectstore.MinChunkSize*2+500, 11)
	wantSHA := seedRemoteObject(t, remote, coldKey, payload)
	remote.ResetStats()

	started := make(chan struct{})
	release := make(chan struct{})
	var headEntered atomic.Int32
	remote.OnHead = func(ctx context.Context, key string) error {
		if headEntered.Add(1) == 1 {
			close(started)
		}
		select {
		case <-release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}

	const callers = 16
	var wg sync.WaitGroup
	metas := make([]objectstore.ObjectMeta, callers)
	errs := make([]error, callers)
	for i := range callers {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			metas[idx], errs[idx] = st.Stat(ctx, coldKey)
		}(i)
	}

	<-started
	time.Sleep(30 * time.Millisecond)
	close(release)
	wg.Wait()
	remote.OnHead = nil

	if got := remote.Stats().HeadCalls; got != 1 {
		t.Fatalf("concurrent cold Stat HeadCalls = %d, want 1", got)
	}
	for i := range callers {
		if errs[i] != nil {
			t.Fatalf("caller %d Stat error = %v", i, errs[i])
		}
		if metas[i].Size != int64(len(payload)) || metas[i].SHA256 != wantSHA ||
			metas[i].CacheState != objectstore.CacheNone || metas[i].LocalCachedBytes != 0 {
			t.Fatalf("caller %d meta = %+v", i, metas[i])
		}
	}

	if _, err := st.Stat(ctx, coldKey); err != nil {
		t.Fatalf("warm Stat error = %v", err)
	}
	if got := remote.Stats().HeadCalls; got != 1 {
		t.Fatalf("warm Stat triggered extra Head: HeadCalls = %d", got)
	}
}

func TestReadAtAlignedUnalignedPartialHitAndParallelFetch(t *testing.T) {
	const chunkSize = objectstore.MinChunkSize
	remote := mem.New()
	st := openTestStore(t, objectstore.Options{
		Backend:            remote,
		ChunkSize:          chunkSize,
		MaxReadConcurrency: 4,
	})
	ctx := context.Background()

	key := objectstore.ObjectKey("lazy-read-multi-chunk")
	payload := makePattern(chunkSize*5+12345, 21)
	seedRemoteObject(t, remote, key, payload)
	remote.ResetStats()

	buf0 := make([]byte, 1024)
	n, err := st.ReadAt(ctx, key, buf0, 128)
	if err != nil || n != len(buf0) || !bytes.Equal(buf0, payload[128:128+1024]) {
		t.Fatalf("ReadAt(chunk 0) = (%d, %v), equal=%v", n, err, bytes.Equal(buf0, payload[128:128+1024]))
	}
	if remote.Stats().HeadCalls != 1 || remote.Stats().GetRangeCalls != 1 {
		t.Fatalf("after chunk 0 stats = %+v, want Head=1 GetRange=1", remote.Stats())
	}

	buf3 := make([]byte, 4096)
	off3 := int64(chunkSize*3 + 500)
	n, err = st.ReadAt(ctx, key, buf3, off3)
	if err != nil || n != len(buf3) || !bytes.Equal(buf3, payload[off3:off3+4096]) {
		t.Fatalf("ReadAt(chunk 3) = (%d, %v)", n, err)
	}
	if remote.Stats().GetRangeCalls != 2 {
		t.Fatalf("after chunk 3 GetRangeCalls = %d, want 2", remote.Stats().GetRangeCalls)
	}

	meta, err := st.Stat(ctx, key)
	if err != nil {
		t.Fatalf("Stat() error = %v", err)
	}
	if meta.CacheState != objectstore.CachePartial || meta.LocalCachedBytes != chunkSize*2 {
		t.Fatalf("partial Stat = %+v, want PARTIAL with %d bytes", meta, chunkSize*2)
	}

	var (
		inFlight atomic.Int32
		maxInFlt atomic.Int32
	)
	remote.OnGetRange = func(ctx context.Context, key string, offset, length int64) error {
		cur := inFlight.Add(1)
		for {
			prev := maxInFlt.Load()
			if cur <= prev || maxInFlt.CompareAndSwap(prev, cur) {
				break
			}
		}
		defer inFlight.Add(-1)
		select {
		case <-time.After(40 * time.Millisecond):
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}

	spanOff := int64(chunkSize - 777)
	spanLen := len(payload) - int(spanOff)
	spanBuf := make([]byte, spanLen)
	n, err = st.ReadAt(ctx, key, spanBuf, spanOff)
	remote.OnGetRange = nil
	if err != nil || n != spanLen {
		t.Fatalf("cross-chunk ReadAt = (%d, %v), want (%d, nil)", n, err, spanLen)
	}
	if !bytes.Equal(spanBuf, payload[spanOff:]) {
		t.Fatal("cross-chunk ReadAt content mismatch")
	}

	if remote.Stats().GetRangeCalls != 6 {
		t.Fatalf("after fetching remaining 4 chunks (1,2,4,5) GetRangeCalls = %d, want 6", remote.Stats().GetRangeCalls)
	}
	if maxInFlt.Load() < 2 {
		t.Fatalf("expected parallel missing chunk fetches, peak concurrency = %d", maxInFlt.Load())
	}
	if maxInFlt.Load() > 4 {
		t.Fatalf("concurrency %d exceeded MaxReadConcurrency 4", maxInFlt.Load())
	}

	meta, err = st.Stat(ctx, key)
	if err != nil {
		t.Fatalf("Stat() after full read error = %v", err)
	}
	if meta.CacheState != objectstore.CacheFull || meta.LocalCachedBytes != int64(len(payload)) {
		t.Fatalf("final Stat = %+v, want FULL %d bytes", meta, len(payload))
	}

	fullBuf := make([]byte, len(payload))
	n, err = st.ReadAt(ctx, key, fullBuf, 0)
	if err != nil || n != len(payload) || !bytes.Equal(fullBuf, payload) {
		t.Fatalf("cached full ReadAt = (%d, %v)", n, err)
	}
	if remote.Stats().GetRangeCalls != 6 {
		t.Fatalf("fully cached read triggered remote GetRange: %d", remote.Stats().GetRangeCalls)
	}
}

func TestReadAtEdgeCasesEOFAndBoundaries(t *testing.T) {
	const chunkSize = objectstore.MinChunkSize
	remote := mem.New()
	st := openTestStore(t, objectstore.Options{
		Backend:   remote,
		ChunkSize: chunkSize,
	})
	ctx := context.Background()

	key := objectstore.ObjectKey("edge-case-object")
	payload := makePattern(chunkSize+500, 33)
	seedRemoteObject(t, remote, key, payload)

	if n, err := st.ReadAt(ctx, "bad/key", make([]byte, 4), 0); n != 0 || !errors.Is(err, objectstore.ErrInvalidInput) {
		t.Fatalf("ReadAt(invalid key) = (%d, %v), want ErrInvalidInput", n, err)
	}
	if n, err := st.ReadAt(ctx, key, make([]byte, 4), -1); n != 0 || !errors.Is(err, objectstore.ErrOutOfRange) {
		t.Fatalf("ReadAt(off=-1) = (%d, %v), want ErrOutOfRange", n, err)
	}
	if n, err := st.ReadAt(ctx, key, nil, 0); n != 0 || err != nil {
		t.Fatalf("ReadAt(empty dst, off=0) = (%d, %v), want (0, nil)", n, err)
	}
	if n, err := st.ReadAt(ctx, key, []byte{}, int64(len(payload))+100); n != 0 || err != nil {
		t.Fatalf("ReadAt(empty dst, off>size) = (%d, %v), want (0, nil)", n, err)
	}
	if n, err := st.ReadAt(ctx, key, make([]byte, 10), int64(len(payload))); n != 0 || !errors.Is(err, io.EOF) {
		t.Fatalf("ReadAt(off==size) = (%d, %v), want (0, io.EOF)", n, err)
	}
	if n, err := st.ReadAt(ctx, key, make([]byte, 10), int64(len(payload)+50)); n != 0 || !errors.Is(err, io.EOF) {
		t.Fatalf("ReadAt(off>size) = (%d, %v), want (0, io.EOF)", n, err)
	}

	tailOff := int64(len(payload) - 200)
	overBuf := make([]byte, 500)
	n, err := st.ReadAt(ctx, key, overBuf, tailOff)
	if n != 200 || !errors.Is(err, io.EOF) {
		t.Fatalf("ReadAt(past EOF) = (%d, %v), want (200, io.EOF)", n, err)
	}
	if !bytes.Equal(overBuf[:n], payload[tailOff:]) {
		t.Fatal("ReadAt(past EOF) bytes mismatch")
	}

	exactBuf := make([]byte, 200)
	n, err = st.ReadAt(ctx, key, exactBuf, tailOff)
	if n != 200 || err != nil {
		t.Fatalf("ReadAt(exact tail) = (%d, %v), want (200, nil)", n, err)
	}
	if !bytes.Equal(exactBuf, payload[tailOff:]) {
		t.Fatal("ReadAt(exact tail) bytes mismatch")
	}
}

func TestReadAtChunkSingleflightAndContextCancellation(t *testing.T) {
	const chunkSize = objectstore.MinChunkSize
	remote := mem.New()
	st := openTestStore(t, objectstore.Options{
		Backend:   remote,
		ChunkSize: chunkSize,
	})

	key := objectstore.ObjectKey("singleflight-chunk-obj")
	payload := makePattern(chunkSize*3, 44)
	seedRemoteObject(t, remote, key, payload)
	if _, err := st.Stat(context.Background(), key); err != nil {
		t.Fatalf("Stat() error = %v", err)
	}
	remote.ResetStats()

	t.Run("dedup_concurrent_chunk_reads", func(t *testing.T) {
		started := make(chan struct{})
		release := make(chan struct{})
		var calls atomic.Int32
		remote.OnGetRange = func(ctx context.Context, k string, offset, length int64) error {
			if calls.Add(1) == 1 {
				close(started)
			}
			select {
			case <-release:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		}

		const workers = 12
		var wg sync.WaitGroup
		errs := make([]error, workers)
		for i := range workers {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				buf := make([]byte, 512)
				off := int64(idx * 100)
				n, err := st.ReadAt(context.Background(), key, buf, off)
				if err != nil {
					errs[idx] = err
					return
				}
				if n != len(buf) || !bytes.Equal(buf, payload[off:off+512]) {
					errs[idx] = fmt.Errorf("mismatch for worker %d", idx)
				}
			}(i)
		}

		<-started
		time.Sleep(30 * time.Millisecond)
		close(release)
		wg.Wait()
		remote.OnGetRange = nil

		for i, err := range errs {
			if err != nil {
				t.Fatalf("worker %d error = %v", i, err)
			}
		}
		if got := remote.Stats().GetRangeCalls; got != 1 {
			t.Fatalf("GetRangeCalls = %d, want 1", got)
		}
	})

	t.Run("partial_waiter_cancel_preserves_flight", func(t *testing.T) {
		remote.ResetStats()
		started := make(chan struct{})
		release := make(chan struct{})
		var flightCanceled atomic.Bool

		remote.OnGetRange = func(ctx context.Context, k string, offset, length int64) error {
			close(started)
			select {
			case <-release:
				return nil
			case <-ctx.Done():
				flightCanceled.Store(true)
				return ctx.Err()
			}
		}

		ctx1, cancel1 := context.WithCancel(context.Background())
		defer cancel1()
		err1 := make(chan error, 1)
		err2 := make(chan error, 1)
		buf2 := make([]byte, 1024)
		off := int64(chunkSize + 100)

		go func() {
			_, err := st.ReadAt(ctx1, key, make([]byte, 1024), off)
			err1 <- err
		}()
		<-started

		go func() {
			_, err := st.ReadAt(context.Background(), key, buf2, off)
			err2 <- err
		}()
		time.Sleep(30 * time.Millisecond)

		cancel1()
		if err := <-err1; !errors.Is(err, context.Canceled) {
			t.Fatalf("cancelled waiter err = %v, want context.Canceled", err)
		}
		time.Sleep(20 * time.Millisecond)
		if flightCanceled.Load() {
			t.Fatal("flightCtx cancelled while remaining waiter active")
		}

		close(release)
		if err := <-err2; err != nil {
			t.Fatalf("surviving waiter err = %v", err)
		}
		remote.OnGetRange = nil

		if !bytes.Equal(buf2, payload[off:off+1024]) {
			t.Fatal("surviving waiter got wrong data")
		}
		if got := remote.Stats().GetRangeCalls; got != 1 {
			t.Fatalf("GetRangeCalls = %d, want 1", got)
		}
	})

	t.Run("all_waiters_cancel_aborts_flight", func(t *testing.T) {
		remote.ResetStats()
		started := make(chan struct{})
		aborted := make(chan struct{})

		remote.OnGetRange = func(ctx context.Context, k string, offset, length int64) error {
			close(started)
			<-ctx.Done()
			close(aborted)
			return ctx.Err()
		}

		ctx1, cancel1 := context.WithCancel(context.Background())
		ctx2, cancel2 := context.WithCancel(context.Background())
		err1 := make(chan error, 1)
		err2 := make(chan error, 1)
		off := int64(chunkSize*2 + 50)

		go func() {
			_, err := st.ReadAt(ctx1, key, make([]byte, 256), off)
			err1 <- err
		}()
		<-started

		go func() {
			_, err := st.ReadAt(ctx2, key, make([]byte, 256), off)
			err2 <- err
		}()
		time.Sleep(30 * time.Millisecond)

		cancel1()
		if err := <-err1; !errors.Is(err, context.Canceled) {
			t.Fatalf("waiter1 err = %v, want context.Canceled", err)
		}
		select {
		case <-aborted:
			t.Fatal("flight aborted before last waiter cancelled")
		default:
		}

		cancel2()
		if err := <-err2; !errors.Is(err, context.Canceled) {
			t.Fatalf("waiter2 err = %v, want context.Canceled", err)
		}

		select {
		case <-aborted:
		case <-time.After(2 * time.Second):
			t.Fatal("flightCtx did not abort after all waiters cancelled")
		}
		remote.OnGetRange = nil

		buf := make([]byte, 256)
		n, err := st.ReadAt(context.Background(), key, buf, off)
		if err != nil || n != 256 || !bytes.Equal(buf, payload[off:off+256]) {
			t.Fatalf("fresh ReadAt after abort = (%d, %v)", n, err)
		}
	})
}

func TestReadAtTruncatedAndOversizedStreamDoesNotPoisonBitmap(t *testing.T) {
	const chunkSize = objectstore.MinChunkSize
	baseRemote := mem.New()
	var mode atomic.Int32
	remote := &customRangeBackend{
		Backend: baseRemote,
		getRange: func(ctx context.Context, key string, offset, length int64) (io.ReadCloser, error) {
			switch mode.Load() {
			case 1:
				return io.NopCloser(bytes.NewReader(make([]byte, length-100))), nil
			case 2:
				return io.NopCloser(bytes.NewReader(make([]byte, length+100))), nil
			case 3:
				return nil, nil
			default:
				return baseRemote.GetRange(ctx, key, offset, length)
			}
		},
	}

	st := openTestStore(t, objectstore.Options{
		Backend:   remote,
		ChunkSize: chunkSize,
	})
	ctx := context.Background()

	key := objectstore.ObjectKey("integrity-check-obj")
	payload := makePattern(chunkSize*2, 55)
	seedRemoteObject(t, baseRemote, key, payload)

	mode.Store(1)
	if _, err := st.ReadAt(ctx, key, make([]byte, 1024), 0); !errors.Is(err, objectstore.ErrIntegrityMismatch) {
		t.Fatalf("truncated stream err = %v, want ErrIntegrityMismatch", err)
	}
	meta, err := st.Stat(ctx, key)
	if err != nil {
		t.Fatalf("Stat() after truncated stream error = %v", err)
	}
	if meta.CacheState != objectstore.CacheNone || meta.LocalCachedBytes != 0 {
		t.Fatalf("truncated stream poisoned bitmap: %+v", meta)
	}

	mode.Store(2)
	if _, err := st.ReadAt(ctx, key, make([]byte, 1024), 0); !errors.Is(err, objectstore.ErrIntegrityMismatch) {
		t.Fatalf("oversized stream err = %v, want ErrIntegrityMismatch", err)
	}
	meta, err = st.Stat(ctx, key)
	if err != nil {
		t.Fatalf("Stat() after oversized stream error = %v", err)
	}
	if meta.CacheState != objectstore.CacheNone || meta.LocalCachedBytes != 0 {
		t.Fatalf("oversized stream poisoned bitmap: %+v", meta)
	}

	mode.Store(3)
	if _, err := st.ReadAt(ctx, key, make([]byte, 1024), 0); !errors.Is(err, objectstore.ErrRemoteUnavailable) {
		t.Fatalf("nil range reader err = %v, want ErrRemoteUnavailable", err)
	}
	meta, err = st.Stat(ctx, key)
	if err != nil {
		t.Fatalf("Stat() after nil range reader error = %v", err)
	}
	if meta.CacheState != objectstore.CacheNone || meta.LocalCachedBytes != 0 {
		t.Fatalf("nil range reader poisoned bitmap: %+v", meta)
	}

	mode.Store(0)
	got := make([]byte, 1024)
	n, err := st.ReadAt(ctx, key, got, 0)
	if err != nil || n != 1024 || !bytes.Equal(got, payload[:1024]) {
		t.Fatalf("recovery ReadAt = (%d, %v)", n, err)
	}
}

func TestPersistenceAcrossRestartAndChunkSizeChange(t *testing.T) {
	const oldChunkSize = objectstore.MinChunkSize
	const newChunkSize = objectstore.MinChunkSize * 2

	dir := t.TempDir()
	remote := mem.New()
	ctx := context.Background()

	st1, err := objectstore.Open(objectstore.Options{
		DataDir:     dir,
		Backend:     remote,
		ChunkSize:   oldChunkSize,
		SyncOnWrite: objectstore.BoolPtr(false),
	})
	if err != nil {
		t.Fatalf("Open(1) error = %v", err)
	}

	localPayload := makePattern(oldChunkSize*2+777, 61)
	localExts, err := st1.Put(ctx, bytes.NewReader(localPayload))
	if err != nil {
		t.Fatalf("Put() error = %v", err)
	}
	if len(localExts) != 1 || localExts[0].Offset != 0 || localExts[0].Length != int64(len(localPayload)) {
		t.Fatalf("Put() extents = %+v", localExts)
	}
	localKey := localExts[0].Key

	partialKey := objectstore.ObjectKey("persisted-partial-obj")
	partialPayload := makePattern(oldChunkSize*4+3333, 62)
	partialSHA := seedRemoteObject(t, remote, partialKey, partialPayload)

	partBuf := make([]byte, 100)
	if _, err := st1.ReadAt(ctx, partialKey, partBuf, 0); err != nil {
		t.Fatalf("ReadAt(chunk 0) error = %v", err)
	}
	if _, err := st1.ReadAt(ctx, partialKey, partBuf, oldChunkSize*2+50); err != nil {
		t.Fatalf("ReadAt(chunk 2) error = %v", err)
	}

	fullKey := objectstore.ObjectKey("persisted-full-obj")
	fullPayload := makePattern(oldChunkSize+1000, 63)
	seedRemoteObject(t, remote, fullKey, fullPayload)
	if _, err := st1.ReadAt(ctx, fullKey, make([]byte, len(fullPayload)), 0); err != nil {
		t.Fatalf("ReadAt(fullKey) error = %v", err)
	}

	if err := st1.Close(); err != nil {
		t.Fatalf("Close(1) error = %v", err)
	}

	remote.ResetStats()

	st2, err := objectstore.Open(objectstore.Options{
		DataDir:     dir,
		Backend:     remote,
		ChunkSize:   newChunkSize,
		SyncOnWrite: objectstore.BoolPtr(false),
	})
	if err != nil {
		t.Fatalf("Open(2) error = %v", err)
	}
	defer st2.Close()

	localMeta, err := st2.Stat(ctx, localKey)
	if err != nil {
		t.Fatalf("Stat(localKey) after reopen error = %v", err)
	}
	if localMeta.CacheState != objectstore.CacheFull || localMeta.LocalCachedBytes != int64(len(localPayload)) {
		t.Fatalf("localMeta after reopen = %+v", localMeta)
	}
	gotLocal := make([]byte, len(localPayload))
	if n, err := st2.ReadAt(ctx, localKey, gotLocal, 0); err != nil || n != len(localPayload) || !bytes.Equal(gotLocal, localPayload) {
		t.Fatalf("ReadAt(localKey) after reopen = (%d, %v)", n, err)
	}

	partialMeta, err := st2.Stat(ctx, partialKey)
	if err != nil {
		t.Fatalf("Stat(partialKey) after reopen error = %v", err)
	}
	if partialMeta.CacheState != objectstore.CachePartial || partialMeta.LocalCachedBytes != oldChunkSize*2 || partialMeta.SHA256 != partialSHA {
		t.Fatalf("partialMeta after reopen = %+v, want PARTIAL %d bytes", partialMeta, oldChunkSize*2)
	}

	gotFull := make([]byte, len(fullPayload))
	if n, err := st2.ReadAt(ctx, fullKey, gotFull, 0); err != nil || n != len(fullPayload) || !bytes.Equal(gotFull, fullPayload) {
		t.Fatalf("ReadAt(fullKey) after reopen = (%d, %v)", n, err)
	}

	c0 := make([]byte, oldChunkSize)
	if n, err := st2.ReadAt(ctx, partialKey, c0, 0); err != nil || n != oldChunkSize || !bytes.Equal(c0, partialPayload[:oldChunkSize]) {
		t.Fatalf("ReadAt(cached chunk 0) after reopen = (%d, %v)", n, err)
	}
	c2 := make([]byte, oldChunkSize)
	if n, err := st2.ReadAt(ctx, partialKey, c2, oldChunkSize*2); err != nil || n != oldChunkSize || !bytes.Equal(c2, partialPayload[oldChunkSize*2:oldChunkSize*3]) {
		t.Fatalf("ReadAt(cached chunk 2) after reopen = (%d, %v)", n, err)
	}
	if remote.Stats().HeadCalls != 0 || remote.Stats().GetRangeCalls != 0 {
		t.Fatalf("cached reads after reopen hit remote: %+v", remote.Stats())
	}

	gotAllPartial := make([]byte, len(partialPayload))
	if n, err := st2.ReadAt(ctx, partialKey, gotAllPartial, 0); err != nil || n != len(partialPayload) || !bytes.Equal(gotAllPartial, partialPayload) {
		t.Fatalf("full ReadAt(partialKey) with different Options.ChunkSize = (%d, %v)", n, err)
	}
	if remote.Stats().GetRangeCalls != 3 {
		t.Fatalf("expected exactly 3 missing persisted 64KiB chunks (1,3,4) fetched, got %d", remote.Stats().GetRangeCalls)
	}

	partialMetaAfter, err := st2.Stat(ctx, partialKey)
	if err != nil {
		t.Fatalf("Stat(partialKey) after completion error = %v", err)
	}
	if partialMetaAfter.CacheState != objectstore.CacheFull || partialMetaAfter.LocalCachedBytes != int64(len(partialPayload)) {
		t.Fatalf("partialMetaAfter = %+v, want FULL %d", partialMetaAfter, len(partialPayload))
	}
}

func TestDeleteSemanticsAndErrorPropagation(t *testing.T) {
	remote := mem.New()
	dir := t.TempDir()
	st := openTestStore(t, objectstore.Options{
		DataDir:   dir,
		Backend:   remote,
		ChunkSize: objectstore.MinChunkSize,
	})
	ctx := context.Background()

	if err := st.Delete(ctx, "invalid/key"); !errors.Is(err, objectstore.ErrInvalidInput) {
		t.Fatalf("Delete(invalid) error = %v, want ErrInvalidInput", err)
	}

	localExts, err := st.Put(ctx, bytes.NewReader(makePattern(1024, 70)))
	if err != nil {
		t.Fatalf("Put() error = %v", err)
	}
	if len(localExts) != 1 {
		t.Fatalf("Put() extents = %+v", localExts)
	}
	localKey := localExts[0].Key
	remote.ResetStats()

	if err := st.Delete(ctx, localKey); err != nil {
		t.Fatalf("Delete(localKey) error = %v", err)
	}
	if remote.Stats().DeleteCalls != 0 {
		t.Fatalf("Delete(purely local object) called remote Delete %d times, want 0", remote.Stats().DeleteCalls)
	}
	if _, err := st.Stat(ctx, localKey); !errors.Is(err, objectstore.ErrNotFound) {
		t.Fatalf("Stat(deleted localKey) = %v, want ErrNotFound", err)
	}
	localRel, _ := objectstore.LocalObjectRelPath(localKey)
	if _, err := os.Stat(filepath.Join(dir, localRel)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("local .data file still exists after Delete: %v", err)
	}

	if err := st.Delete(ctx, "never-existed"); err != nil {
		t.Fatalf("Delete(missing) error = %v, want nil", err)
	}
	if err := st.Delete(ctx, "never-existed"); err != nil {
		t.Fatalf("second Delete(missing) error = %v, want nil", err)
	}

	discKey := objectstore.ObjectKey("remote-discovered-delete")
	seedRemoteObject(t, remote, discKey, makePattern(objectstore.MinChunkSize+500, 71))
	if _, err := st.ReadAt(ctx, discKey, make([]byte, 128), 0); err != nil {
		t.Fatalf("ReadAt(discKey) error = %v", err)
	}
	remote.ResetStats()

	remote.OnDelete = func(ctx context.Context, key string) error {
		return backend.ErrUnavailable
	}
	if err := st.Delete(ctx, discKey); !errors.Is(err, objectstore.ErrRemoteUnavailable) {
		t.Fatalf("Delete(remote fail) error = %v, want ErrRemoteUnavailable", err)
	}
	remote.OnDelete = nil

	if _, err := st.Stat(ctx, discKey); err != nil {
		t.Fatalf("Stat(discKey) after failed remote Delete = %v, want metadata preserved", err)
	}
	if err := st.Delete(ctx, discKey); err != nil {
		t.Fatalf("retry Delete(discKey) error = %v", err)
	}
	if _, err := st.Stat(ctx, discKey); !errors.Is(err, objectstore.ErrNotFound) {
		t.Fatalf("Stat(deleted discKey) = %v, want ErrNotFound", err)
	}
	discRel, _ := objectstore.LocalObjectRelPath(discKey)
	if _, err := os.Stat(filepath.Join(dir, discRel)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("discKey .data file still exists: %v", err)
	}

	coldKey := objectstore.ObjectKey("remote-cold-delete")
	coldRemoteKey, _ := objectstore.RemoteObjectKey(coldKey)
	seedRemoteObject(t, remote, coldKey, makePattern(2048, 72))
	remote.ResetStats()

	if err := st.Delete(ctx, coldKey); err != nil {
		t.Fatalf("Delete(coldKey) error = %v", err)
	}
	if remote.Stats().DeleteCalls != 1 {
		t.Fatalf("Delete(coldKey) DeleteCalls = %d, want 1", remote.Stats().DeleteCalls)
	}
	if _, err := remote.Head(ctx, coldRemoteKey); !errors.Is(err, backend.ErrNotFound) {
		t.Fatalf("remote.Head(deleted coldKey) = %v, want ErrNotFound", err)
	}
}

func TestConcurrentReadAtAndDeleteStress(t *testing.T) {
	const chunkSize = objectstore.MinChunkSize
	dir := t.TempDir()
	remote := mem.New()
	st, err := objectstore.Open(objectstore.Options{
		DataDir:            dir,
		Backend:            remote,
		ChunkSize:          chunkSize,
		MaxReadConcurrency: 8,
		MaxOpenFiles:       4,
		SyncOnWrite:        objectstore.BoolPtr(false),
	})
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}

	const numKeys = 10
	keys := make([]objectstore.ObjectKey, numKeys)
	payloads := make([][]byte, numKeys)
	for i := range numKeys {
		k := objectstore.ObjectKey(fmt.Sprintf("stress-obj-%02d", i))
		p := makePattern(chunkSize*3+1234, byte(i+1))
		seedRemoteObject(t, remote, k, p)
		keys[i] = k
		payloads[i] = p
	}

	remote.OnGetRange = func(ctx context.Context, key string, offset, length int64) error {
		select {
		case <-time.After(2 * time.Millisecond):
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}

	var wg sync.WaitGroup
	for i := range numKeys {
		k := keys[i]
		p := payloads[i]
		for r := range 4 {
			wg.Add(1)
			go func(readerID int) {
				defer wg.Done()
				for iter := range 12 {
					readCtx := context.Background()
					var cancel context.CancelFunc
					if (iter+readerID)%3 == 0 {
						readCtx, cancel = context.WithTimeout(context.Background(), 3*time.Millisecond)
					}
					off := int64((iter * 17321) % (len(p) - 512))
					buf := make([]byte, 512)
					n, err := st.ReadAt(readCtx, k, buf, off)
					if cancel != nil {
						cancel()
					}
					if err == nil {
						if n != len(buf) || !bytes.Equal(buf, p[off:off+512]) {
							t.Errorf("ReadAt(%s) corrupted data", k)
						}
					} else if !errors.Is(err, objectstore.ErrNotFound) &&
						!errors.Is(err, context.DeadlineExceeded) &&
						!errors.Is(err, context.Canceled) {
						t.Errorf("ReadAt(%s) unexpected err = %v", k, err)
					}
				}
			}(r)
		}

		wg.Add(1)
		go func() {
			defer wg.Done()
			time.Sleep(10 * time.Millisecond)
			if err := st.Delete(context.Background(), k); err != nil {
				t.Errorf("Delete(%s) error = %v", k, err)
			}
		}()
	}

	wg.Wait()
	remote.OnGetRange = nil

	for _, k := range keys {
		if err := st.Delete(context.Background(), k); err != nil {
			t.Fatalf("final Delete(%s) error = %v", k, err)
		}
		if _, err := st.Stat(context.Background(), k); !errors.Is(err, objectstore.ErrNotFound) {
			t.Fatalf("live store Stat(%s) after final Delete = %v, want ErrNotFound", k, err)
		}
	}
	if err := st.Close(); err != nil {
		t.Fatalf("Close() error = %v", err)
	}

	offline, err := objectstore.Open(objectstore.Options{
		DataDir:   dir,
		Backend:   nil,
		ChunkSize: chunkSize,
	})
	if err != nil {
		t.Fatalf("reopen offline error = %v", err)
	}
	defer offline.Close()

	for _, k := range keys {
		if _, err := offline.Stat(context.Background(), k); !errors.Is(err, objectstore.ErrNotFound) {
			t.Fatalf("ghost metadata resurrected for %s: err = %v", k, err)
		}
		rel, _ := objectstore.LocalObjectRelPath(k)
		if _, err := os.Stat(filepath.Join(dir, rel)); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("ghost local file resurrected for %s: err = %v", k, err)
		}
	}
}

func TestOfflineModeBoundedFDCacheAndPostClose(t *testing.T) {
	dir := t.TempDir()
	st, err := objectstore.Open(objectstore.Options{
		DataDir:      dir,
		Backend:      nil,
		ChunkSize:    objectstore.MinChunkSize,
		MaxOpenFiles: 2,
		SyncOnWrite:  objectstore.BoolPtr(false),
	})
	if err != nil {
		t.Fatalf("Open(offline) error = %v", err)
	}
	ctx := context.Background()

	if _, err := st.Stat(ctx, "offline-missing"); !errors.Is(err, objectstore.ErrNotFound) {
		t.Fatalf("offline Stat(missing) = %v, want ErrNotFound", err)
	}
	if _, err := st.ReadAt(ctx, "offline-missing", make([]byte, 8), 0); !errors.Is(err, objectstore.ErrNotFound) {
		t.Fatalf("offline ReadAt(missing) = %v, want ErrNotFound", err)
	}
	if err := st.Delete(ctx, "offline-missing"); err != nil {
		t.Fatalf("offline Delete(missing) = %v, want nil", err)
	}

	const count = 8
	keys := make([]objectstore.ObjectKey, count)
	payloads := make([][]byte, count)
	for i := range count {
		payloads[i] = makePattern(8192+i*137, byte(80+i))
		exts, err := st.Put(ctx, bytes.NewReader(payloads[i]), objectstore.WithNewObject())
		if err != nil {
			t.Fatalf("Put(%d) error = %v", i, err)
		}
		if len(exts) != 1 || exts[0].Offset != 0 || exts[0].Length != int64(len(payloads[i])) {
			t.Fatalf("Put(%d) extents = %+v", i, exts)
		}
		keys[i] = exts[0].Key
	}

	var wg sync.WaitGroup
	for i := range count {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			for range 10 {
				buf := make([]byte, len(payloads[idx]))
				n, err := st.ReadAt(ctx, keys[idx], buf, 0)
				if err != nil || n != len(buf) || !bytes.Equal(buf, payloads[idx]) {
					t.Errorf("concurrent LRU ReadAt(%d) = (%d, %v)", idx, n, err)
				}
			}
		}(i)
	}
	wg.Wait()

	if err := st.Close(); err != nil {
		t.Fatalf("first Close() error = %v", err)
	}
	if err := st.Close(); err != nil {
		t.Fatalf("second Close() error = %v", err)
	}

	if _, err := st.Put(ctx, bytes.NewReader([]byte("x"))); !errors.Is(err, objectstore.ErrClosed) {
		t.Fatalf("post-close Put error = %v, want ErrClosed", err)
	}
	if _, err := st.Stat(ctx, keys[0]); !errors.Is(err, objectstore.ErrClosed) {
		t.Fatalf("post-close Stat error = %v, want ErrClosed", err)
	}
	if _, err := st.ReadAt(ctx, keys[0], make([]byte, 4), 0); !errors.Is(err, objectstore.ErrClosed) {
		t.Fatalf("post-close ReadAt error = %v, want ErrClosed", err)
	}
	if err := st.Delete(ctx, keys[0]); !errors.Is(err, objectstore.ErrClosed) {
		t.Fatalf("post-close Delete error = %v, want ErrClosed", err)
	}
}
