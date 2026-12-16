package objectstore_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/google/uuid"

	"github.com/starsrc/bowl/internal/objectstore"
	"github.com/starsrc/bowl/internal/objectstore/backend/mem"
)

func TestCreateWriterStreamingAndCommit(t *testing.T) {
	ctx := context.Background()
	remote := mem.New()
	dataDir := t.TempDir()
	st, err := objectstore.Open(objectstore.Options{
		DataDir:   dataDir,
		Backend:   remote,
		ChunkSize: objectstore.MinChunkSize,
	})
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	defer func() {
		_ = st.Close()
	}()

	payload := bytes.Repeat([]byte("bowl-streaming-writer-payload-"), 6000)
	wantDigestBytes := sha256.Sum256(payload)
	wantDigest := hex.EncodeToString(wantDigestBytes[:])

	w, err := st.Create(ctx)
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}
	defer func() {
		if closeErr := w.Close(); closeErr != nil {
			t.Errorf("deferred Close() after Commit error = %v", closeErr)
		}
	}()

	if n, err := w.Write(nil); err != nil || n != 0 {
		t.Fatalf("Write(nil) = (%d, %v), want (0, nil)", n, err)
	}

	step := 17321
	for off := 0; off < len(payload); off += step {
		end := min(off+step, len(payload))
		n, err := w.Write(payload[off:end])
		if err != nil || n != end-off {
			t.Fatalf("Write(%d:%d) = (%d, %v)", off, end, n, err)
		}
	}

	key, err := w.Commit()
	if err != nil {
		t.Fatalf("Commit() error = %v", err)
	}
	parsed, err := uuid.Parse(string(key))
	if err != nil || parsed.Version() != 7 {
		t.Fatalf("Commit() key = %q (err=%v, ver=%v), want UUIDv7", key, err, parsed.Version())
	}

	if stats := remote.Stats(); stats.PutCalls != 0 || stats.HeadCalls != 0 || stats.GetRangeCalls != 0 || stats.DeleteCalls != 0 {
		t.Fatalf("Create/Commit made remote calls: %+v", stats)
	}

	if _, err := w.Write([]byte("more")); !errors.Is(err, objectstore.ErrClosed) {
		t.Fatalf("Write() after Commit error = %v, want ErrClosed", err)
	}
	if _, err := w.Commit(); !errors.Is(err, objectstore.ErrClosed) {
		t.Fatalf("second Commit() error = %v, want ErrClosed", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close() after Commit error = %v", err)
	}

	meta, err := st.Stat(ctx, key)
	if err != nil {
		t.Fatalf("Stat() error = %v", err)
	}
	if meta.Key != key || meta.Size != int64(len(payload)) || meta.SHA256 != wantDigest || meta.CacheState != objectstore.CacheFull || meta.LocalCachedBytes != int64(len(payload)) {
		t.Fatalf("Stat() = %+v, want size=%d sha=%s FULL", meta, len(payload), wantDigest)
	}

	got := make([]byte, len(payload))
	n, err := st.ReadAt(ctx, key, got, 0)
	if err != nil || n != len(payload) || !bytes.Equal(got, payload) {
		t.Fatalf("ReadAt() = (%d, %v), match=%v", n, err, bytes.Equal(got, payload))
	}

	tmpEntries, err := os.ReadDir(filepath.Join(dataDir, "tmp"))
	if err != nil {
		t.Fatalf("ReadDir(tmp) error = %v", err)
	}
	if len(tmpEntries) != 0 {
		t.Fatalf("tmp dir has leftover files after Commit: %d", len(tmpEntries))
	}

	if err := st.Close(); err != nil {
		t.Fatalf("Close() error = %v", err)
	}

	reopened, err := objectstore.Open(objectstore.Options{
		DataDir:   dataDir,
		Backend:   remote,
		ChunkSize: objectstore.MinChunkSize,
	})
	if err != nil {
		t.Fatalf("reopen Open() error = %v", err)
	}
	defer func() {
		_ = reopened.Close()
	}()

	got2 := make([]byte, len(payload))
	if n, err := reopened.ReadAt(ctx, key, got2, 0); err != nil || n != len(payload) || !bytes.Equal(got2, payload) {
		t.Fatalf("reopened ReadAt() = (%d, %v), match=%v", n, err, bytes.Equal(got2, payload))
	}
}

func TestCreateWriterEmptyObject(t *testing.T) {
	ctx := context.Background()
	st, err := objectstore.Open(objectstore.Options{
		DataDir:     t.TempDir(),
		SyncOnWrite: objectstore.BoolPtr(false),
	})
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	defer func() {
		_ = st.Close()
	}()

	w, err := st.Create(ctx)
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}
	key, err := w.Commit()
	if err != nil {
		t.Fatalf("Commit(empty) error = %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close() error = %v", err)
	}

	emptyDigestBytes := sha256.Sum256(nil)
	wantDigest := hex.EncodeToString(emptyDigestBytes[:])

	meta, err := st.Stat(ctx, key)
	if err != nil {
		t.Fatalf("Stat(empty) error = %v", err)
	}
	if meta.Size != 0 || meta.SHA256 != wantDigest || meta.CacheState != objectstore.CacheFull || meta.LocalCachedBytes != 0 {
		t.Fatalf("Stat(empty) = %+v", meta)
	}

	buf := make([]byte, 8)
	n, err := st.ReadAt(ctx, key, buf, 0)
	if n != 0 || !errors.Is(err, io.EOF) {
		t.Fatalf("ReadAt(empty) = (%d, %v), want (0, io.EOF)", n, err)
	}
}

func TestCreateWriterAbortOnCloseCleansTempFile(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()
	st, err := objectstore.Open(objectstore.Options{
		DataDir:     dataDir,
		SyncOnWrite: objectstore.BoolPtr(false),
	})
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	defer func() {
		_ = st.Close()
	}()

	w, err := st.Create(ctx)
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}
	if _, err := w.Write([]byte("uncommitted-data")); err != nil {
		t.Fatalf("Write() error = %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close() error = %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("second Close() error = %v", err)
	}
	if _, err := w.Write([]byte("after-close")); !errors.Is(err, objectstore.ErrClosed) {
		t.Fatalf("Write() after Close error = %v, want ErrClosed", err)
	}
	if _, err := w.Commit(); !errors.Is(err, objectstore.ErrClosed) {
		t.Fatalf("Commit() after Close error = %v, want ErrClosed", err)
	}

	tmpEntries, err := os.ReadDir(filepath.Join(dataDir, "tmp"))
	if err != nil {
		t.Fatalf("ReadDir(tmp) error = %v", err)
	}
	if len(tmpEntries) != 0 {
		t.Fatalf("tmp dir has leftover files after abort: %d", len(tmpEntries))
	}
}

func TestCreateWriterContextCancelAndStoreClose(t *testing.T) {
	dataDir := t.TempDir()
	st, err := objectstore.Open(objectstore.Options{
		DataDir:     dataDir,
		SyncOnWrite: objectstore.BoolPtr(false),
	})
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}

	canceledCtx, cancelNow := context.WithCancel(context.Background())
	cancelNow()
	if _, err := st.Create(canceledCtx); !errors.Is(err, context.Canceled) {
		t.Fatalf("Create(canceled) error = %v, want context.Canceled", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	w1, err := st.Create(ctx)
	if err != nil {
		t.Fatalf("Create(ctx) error = %v", err)
	}
	if _, err := w1.Write([]byte("partial")); err != nil {
		t.Fatalf("w1.Write() error = %v", err)
	}
	cancel()
	if _, err := w1.Write([]byte("more")); !errors.Is(err, context.Canceled) {
		t.Fatalf("w1.Write() after cancel error = %v, want context.Canceled", err)
	}
	if _, err := w1.Commit(); !errors.Is(err, context.Canceled) {
		t.Fatalf("w1.Commit() after cancel error = %v, want context.Canceled", err)
	}
	if err := w1.Close(); err != nil {
		t.Fatalf("w1.Close() error = %v", err)
	}

	w2, err := st.Create(context.Background())
	if err != nil {
		t.Fatalf("Create(w2) error = %v", err)
	}
	if _, err := w2.Write([]byte("before-store-close")); err != nil {
		t.Fatalf("w2.Write() error = %v", err)
	}
	if err := st.Close(); err != nil {
		t.Fatalf("st.Close() error = %v", err)
	}
	if _, err := w2.Write([]byte("after-store-close")); !errors.Is(err, objectstore.ErrClosed) {
		t.Fatalf("w2.Write() after store close error = %v, want ErrClosed", err)
	}
	if _, err := w2.Commit(); !errors.Is(err, objectstore.ErrClosed) {
		t.Fatalf("w2.Commit() after store close error = %v, want ErrClosed", err)
	}
	if err := w2.Close(); err != nil {
		t.Fatalf("w2.Close() error = %v", err)
	}
	if _, err := st.Create(context.Background()); !errors.Is(err, objectstore.ErrClosed) {
		t.Fatalf("Create() after store close error = %v, want ErrClosed", err)
	}

	tmpEntries, err := os.ReadDir(filepath.Join(dataDir, "tmp"))
	if err != nil {
		t.Fatalf("ReadDir(tmp) error = %v", err)
	}
	if len(tmpEntries) != 0 {
		t.Fatalf("tmp dir has leftover files: %d", len(tmpEntries))
	}
}

func TestCreateWriterConcurrentStress(t *testing.T) {
	ctx := context.Background()
	st, err := objectstore.Open(objectstore.Options{
		DataDir:     t.TempDir(),
		SyncOnWrite: objectstore.BoolPtr(false),
	})
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	defer func() {
		_ = st.Close()
	}()

	const workers = 16
	var wg sync.WaitGroup
	wg.Add(workers)
	for i := range workers {
		go func(id int) {
			defer wg.Done()
			w, err := st.Create(ctx)
			if err != nil {
				t.Errorf("worker %d Create() error = %v", id, err)
				return
			}
			defer func() {
				_ = w.Close()
			}()

			payload := bytes.Repeat([]byte{byte('a' + id)}, 4096+id*137)
			if _, err := io.Copy(w, bytes.NewReader(payload)); err != nil {
				t.Errorf("worker %d io.Copy() error = %v", id, err)
				return
			}
			key, err := w.Commit()
			if err != nil {
				t.Errorf("worker %d Commit() error = %v", id, err)
				return
			}

			got := make([]byte, len(payload))
			n, err := st.ReadAt(ctx, key, got, 0)
			if err != nil || n != len(payload) || !bytes.Equal(got, payload) {
				t.Errorf("worker %d ReadAt() = (%d, %v), match=%v", id, n, err, bytes.Equal(got, payload))
			}
		}(i)
	}
	wg.Wait()
}
