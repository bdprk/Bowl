package mem_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"math"
	"strings"
	"sync"
	"testing"

	"github.com/starsrc/bowl/internal/objectstore"
	"github.com/starsrc/bowl/internal/objectstore/mem"
)

type errReader struct {
	err error
}

func (e errReader) Read([]byte) (int, error) {
	return 0, e.err
}

func TestBackendZeroValueUsable(t *testing.T) {
	ctx := context.Background()
	var b mem.Backend

	if _, err := b.Head(ctx, "missing"); !errors.Is(err, objectstore.ErrNotFound) {
		t.Fatalf("Head(missing) = %v, want ErrNotFound", err)
	}
	if _, err := b.GetRange(ctx, "missing", 0, 10); !errors.Is(err, objectstore.ErrNotFound) {
		t.Fatalf("GetRange(missing) = %v, want ErrNotFound", err)
	}
	if err := b.Delete(ctx, "missing"); err != nil {
		t.Fatalf("Delete(missing) = %v, want nil", err)
	}
	if err := b.Put(ctx, "k1", strings.NewReader("hello"), 5, nil); err != nil {
		t.Fatalf("Put(k1) = %v, want nil", err)
	}
	meta, err := b.Head(ctx, "k1")
	if err != nil {
		t.Fatalf("Head(k1) = %v", err)
	}
	if meta.Size != 5 {
		t.Fatalf("Head(k1).Size = %d, want 5", meta.Size)
	}
}

func TestBackendPutHeadDelete(t *testing.T) {
	ctx := context.Background()
	b := mem.New()

	payload := []byte("immutable-object-payload")
	sum := sha256.Sum256(payload)
	wantSHA := hex.EncodeToString(sum[:])

	err := b.Put(ctx, "objects/aa/bb/obj1", bytes.NewReader(payload), int64(len(payload)), map[string]string{
		objectstore.RemoteMetaSHA256Key: wantSHA,
	})
	if err != nil {
		t.Fatalf("Put() error = %v", err)
	}

	meta, err := b.Head(ctx, "objects/aa/bb/obj1")
	if err != nil {
		t.Fatalf("Head() error = %v", err)
	}
	if meta.Size != int64(len(payload)) {
		t.Fatalf("meta.Size = %d, want %d", meta.Size, len(payload))
	}
	if meta.SHA256 != wantSHA {
		t.Fatalf("meta.SHA256 = %q, want %q", meta.SHA256, wantSHA)
	}
	if len(meta.ETag) < 3 || meta.ETag[0] != '"' || meta.ETag[len(meta.ETag)-1] != '"' {
		t.Fatalf("meta.ETag = %q, want quoted digest string", meta.ETag)
	}

	payload2 := []byte("updated")
	if err := b.Put(ctx, "objects/aa/bb/obj1", bytes.NewReader(payload2), -1, nil); err != nil {
		t.Fatalf("Put(unknown size) error = %v", err)
	}
	meta2, err := b.Head(ctx, "objects/aa/bb/obj1")
	if err != nil {
		t.Fatalf("Head() after overwrite error = %v", err)
	}
	if meta2.Size != int64(len(payload2)) || meta2.SHA256 != "" || meta2.ETag == meta.ETag {
		t.Fatalf("unexpected overwritten meta: %+v (previous ETag %q)", meta2, meta.ETag)
	}

	if err := b.Put(ctx, "empty", bytes.NewReader(nil), 0, nil); err != nil {
		t.Fatalf("Put(empty) error = %v", err)
	}
	emptyMeta, err := b.Head(ctx, "empty")
	if err != nil {
		t.Fatalf("Head(empty) error = %v", err)
	}
	if emptyMeta.Size != 0 || emptyMeta.ETag == "" {
		t.Fatalf("Head(empty) = %+v, want Size=0 and non-empty ETag", emptyMeta)
	}
	if _, err := b.GetRange(ctx, "empty", 0, 1); !errors.Is(err, objectstore.ErrOutOfRange) {
		t.Fatalf("GetRange(empty, 0, 1) error = %v, want ErrOutOfRange", err)
	}

	if err := b.Delete(ctx, "objects/aa/bb/obj1"); err != nil {
		t.Fatalf("Delete() error = %v", err)
	}
	if _, err := b.Head(ctx, "objects/aa/bb/obj1"); !errors.Is(err, objectstore.ErrNotFound) {
		t.Fatalf("Head() after Delete error = %v, want ErrNotFound", err)
	}
	if err := b.Delete(ctx, "objects/aa/bb/obj1"); err != nil {
		t.Fatalf("second Delete() error = %v, want nil", err)
	}
}

func TestBackendPutValidation(t *testing.T) {
	ctx := context.Background()
	b := mem.New()

	if err := b.Put(ctx, "k", strings.NewReader("original"), 8, nil); err != nil {
		t.Fatalf("seed Put error = %v", err)
	}

	cases := []struct {
		name   string
		key    string
		reader io.Reader
		size   int64
		want   error
	}{
		{name: "empty_key", key: "", reader: strings.NewReader("x"), size: 1, want: objectstore.ErrInvalidInput},
		{name: "nil_reader", key: "k", reader: nil, size: 0, want: objectstore.ErrInvalidInput},
		{name: "short_payload", key: "k", reader: strings.NewReader("abc"), size: 5, want: objectstore.ErrInvalidInput},
		{name: "long_payload", key: "k", reader: strings.NewReader("abcdef"), size: 5, want: objectstore.ErrInvalidInput},
		{name: "zero_size_non_empty", key: "k", reader: strings.NewReader("a"), size: 0, want: objectstore.ErrInvalidInput},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := b.Put(ctx, tc.key, tc.reader, tc.size, nil)
			if !errors.Is(err, tc.want) {
				t.Fatalf("Put() error = %v, want %v", err, tc.want)
			}
		})
	}

	boom := errors.New("read failed")
	if err := b.Put(ctx, "k", errReader{err: boom}, 10, nil); !errors.Is(err, boom) {
		t.Fatalf("Put(errReader) error = %v, want %v", err, boom)
	}

	rc, err := b.GetRange(ctx, "k", 0, 100)
	if err != nil {
		t.Fatalf("GetRange(k) error = %v", err)
	}
	got, err := io.ReadAll(rc)
	_ = rc.Close()
	if err != nil {
		t.Fatalf("ReadAll() error = %v", err)
	}
	if string(got) != "original" {
		t.Fatalf("payload after failed Puts = %q, want %q", got, "original")
	}
}

func TestBackendGetRange(t *testing.T) {
	ctx := context.Background()
	b := mem.New()

	const data = "0123456789abcdef"
	if err := b.Put(ctx, "obj", strings.NewReader(data), int64(len(data)), nil); err != nil {
		t.Fatalf("Put() error = %v", err)
	}

	validCases := []struct {
		name   string
		offset int64
		length int64
		want   string
	}{
		{name: "full", offset: 0, length: int64(len(data)), want: data},
		{name: "prefix", offset: 0, length: 4, want: "0123"},
		{name: "middle", offset: 4, length: 6, want: "456789"},
		{name: "last_byte", offset: int64(len(data) - 1), length: 1, want: "f"},
		{name: "clamped_past_eof", offset: 12, length: 100, want: "cdef"},
		{name: "overflow_length", offset: 10, length: math.MaxInt64, want: "abcdef"},
	}

	for _, tc := range validCases {
		t.Run("valid/"+tc.name, func(t *testing.T) {
			rc, err := b.GetRange(ctx, "obj", tc.offset, tc.length)
			if err != nil {
				t.Fatalf("GetRange(%d, %d) error = %v", tc.offset, tc.length, err)
			}
			got, err := io.ReadAll(rc)
			if err != nil {
				t.Fatalf("ReadAll() error = %v", err)
			}
			if string(got) != tc.want {
				t.Fatalf("GetRange(%d, %d) = %q, want %q", tc.offset, tc.length, got, tc.want)
			}
			if err := rc.Close(); err != nil {
				t.Fatalf("Close() error = %v", err)
			}
			if err := rc.Close(); err != nil {
				t.Fatalf("second Close() error = %v", err)
			}
			if _, err := rc.Read(make([]byte, 1)); err == nil {
				t.Fatal("Read() after Close() = nil, want error")
			}
		})
	}

	errCases := []struct {
		name   string
		key    string
		offset int64
		length int64
		want   error
	}{
		{name: "empty_key", key: "", offset: 0, length: 1, want: objectstore.ErrInvalidInput},
		{name: "negative_offset", key: "obj", offset: -1, length: 4, want: objectstore.ErrInvalidInput},
		{name: "zero_length", key: "obj", offset: 0, length: 0, want: objectstore.ErrInvalidInput},
		{name: "negative_length", key: "obj", offset: 0, length: -5, want: objectstore.ErrInvalidInput},
		{name: "missing_key", key: "absent", offset: 0, length: 4, want: objectstore.ErrNotFound},
		{name: "offset_at_size", key: "obj", offset: int64(len(data)), length: 1, want: objectstore.ErrOutOfRange},
		{name: "offset_beyond_size", key: "obj", offset: int64(len(data)) + 10, length: 4, want: objectstore.ErrOutOfRange},
	}

	for _, tc := range errCases {
		t.Run("error/"+tc.name, func(t *testing.T) {
			rc, err := b.GetRange(ctx, tc.key, tc.offset, tc.length)
			if rc != nil {
				_ = rc.Close()
			}
			if !errors.Is(err, tc.want) {
				t.Fatalf("GetRange(%q, %d, %d) error = %v, want %v", tc.key, tc.offset, tc.length, err, tc.want)
			}
		})
	}

	rc, err := b.GetRange(ctx, "obj", 0, 6)
	if err != nil {
		t.Fatalf("GetRange() error = %v", err)
	}
	if err := b.Put(ctx, "obj", strings.NewReader("ZZZZZZZZZZZZZZZZ"), 16, nil); err != nil {
		t.Fatalf("overwrite Put error = %v", err)
	}
	if err := b.Delete(ctx, "obj"); err != nil {
		t.Fatalf("Delete error = %v", err)
	}
	got, err := io.ReadAll(rc)
	_ = rc.Close()
	if err != nil {
		t.Fatalf("ReadAll() after overwrite/delete error = %v", err)
	}
	if string(got) != "012345" {
		t.Fatalf("snapshot read = %q, want %q", got, "012345")
	}
}

func TestBackendStatsAndReset(t *testing.T) {
	ctx := context.Background()
	b := mem.New()

	if err := b.Put(ctx, "k", strings.NewReader("abcdefghij"), 10, nil); err != nil {
		t.Fatalf("Put() error = %v", err)
	}
	if _, err := b.Head(ctx, "k"); err != nil {
		t.Fatalf("Head() error = %v", err)
	}
	if _, err := b.Head(ctx, "missing"); !errors.Is(err, objectstore.ErrNotFound) {
		t.Fatalf("Head(missing) error = %v", err)
	}

	rc1, err := b.GetRange(ctx, "k", 0, 6)
	if err != nil {
		t.Fatalf("GetRange(1) error = %v", err)
	}
	if _, err := io.ReadAll(rc1); err != nil {
		t.Fatalf("ReadAll(1) error = %v", err)
	}
	_ = rc1.Close()

	rc2, err := b.GetRange(ctx, "k", 2, 5)
	if err != nil {
		t.Fatalf("GetRange(2) error = %v", err)
	}
	buf := make([]byte, 3)
	if _, err := io.ReadFull(rc2, buf); err != nil {
		t.Fatalf("ReadFull(2) error = %v", err)
	}
	_ = rc2.Close()

	if err := b.Delete(ctx, "k"); err != nil {
		t.Fatalf("Delete() error = %v", err)
	}

	got := b.Stats()
	want := mem.Stats{
		HeadCalls:     2,
		GetRangeCalls: 2,
		PutCalls:      1,
		DeleteCalls:   1,
		BytesRead:     9,
	}
	if got != want {
		t.Fatalf("Stats() = %+v, want %+v", got, want)
	}

	b.ResetStats()
	if got := b.Stats(); got != (mem.Stats{}) {
		t.Fatalf("Stats() after ResetStats = %+v, want zero", got)
	}
}

func TestBackendHooksAndConcurrencyBarrier(t *testing.T) {
	ctx := context.Background()
	b := mem.New()

	if err := b.Put(ctx, "seed", strings.NewReader("hello"), 5, nil); err != nil {
		t.Fatalf("seed Put error = %v", err)
	}

	injected := objectstore.ErrRemoteUnavailable

	b.OnHead = func(context.Context, string) error { return injected }
	if _, err := b.Head(ctx, "seed"); !errors.Is(err, injected) {
		t.Fatalf("Head with OnHead error = %v, want %v", err, injected)
	}
	b.OnHead = nil

	b.OnPut = func(context.Context, string, int64, map[string]string) error { return injected }
	if err := b.Put(ctx, "blocked", strings.NewReader("x"), 1, nil); !errors.Is(err, injected) {
		t.Fatalf("Put with OnPut error = %v, want %v", err, injected)
	}
	b.OnPut = nil
	if _, err := b.Head(ctx, "blocked"); !errors.Is(err, objectstore.ErrNotFound) {
		t.Fatalf("blocked Put unexpectedly wrote object: err = %v", err)
	}

	b.OnDelete = func(context.Context, string) error { return injected }
	if err := b.Delete(ctx, "seed"); !errors.Is(err, injected) {
		t.Fatalf("Delete with OnDelete error = %v, want %v", err, injected)
	}
	b.OnDelete = nil
	if _, err := b.Head(ctx, "seed"); err != nil {
		t.Fatalf("seed should still exist after failed Delete hook: err = %v", err)
	}

	entered := make(chan struct{})
	release := make(chan struct{})
	b.OnGetRange = func(context.Context, string, int64, int64) error {
		close(entered)
		<-release
		return nil
	}

	errCh := make(chan error, 1)
	go func() {
		rc, err := b.GetRange(ctx, "seed", 0, 5)
		if err != nil {
			errCh <- err
			return
		}
		_, err = io.ReadAll(rc)
		_ = rc.Close()
		errCh <- err
	}()

	<-entered
	if err := b.Put(ctx, "concurrent-write", strings.NewReader("ok"), 2, nil); err != nil {
		t.Fatalf("Put while OnGetRange blocked failed: %v", err)
	}
	close(release)

	if err := <-errCh; err != nil {
		t.Fatalf("GetRange after barrier release error = %v", err)
	}
}

func TestBackendContextCancellation(t *testing.T) {
	b := mem.New()
	if err := b.Put(context.Background(), "k", strings.NewReader("payload"), 7, nil); err != nil {
		t.Fatalf("seed Put error = %v", err)
	}

	canceled, cancel := context.WithCancel(context.Background())
	cancel()

	if _, err := b.Head(canceled, "k"); !errors.Is(err, context.Canceled) {
		t.Fatalf("Head(canceled) error = %v, want context.Canceled", err)
	}
	if _, err := b.GetRange(canceled, "k", 0, 4); !errors.Is(err, context.Canceled) {
		t.Fatalf("GetRange(canceled) error = %v, want context.Canceled", err)
	}
	if err := b.Put(canceled, "k2", strings.NewReader("a"), 1, nil); !errors.Is(err, context.Canceled) {
		t.Fatalf("Put(canceled) error = %v, want context.Canceled", err)
	}
	if err := b.Delete(canceled, "k"); !errors.Is(err, context.Canceled) {
		t.Fatalf("Delete(canceled) error = %v, want context.Canceled", err)
	}

	streamCtx, streamCancel := context.WithCancel(context.Background())
	rc, err := b.GetRange(streamCtx, "k", 0, 7)
	if err != nil {
		t.Fatalf("GetRange() error = %v", err)
	}
	buf := make([]byte, 2)
	if _, err := rc.Read(buf); err != nil {
		t.Fatalf("initial Read error = %v", err)
	}
	streamCancel()
	if _, err := rc.Read(buf); !errors.Is(err, context.Canceled) {
		t.Fatalf("Read after cancel error = %v, want context.Canceled", err)
	}
	_ = rc.Close()
}

func TestBackendConcurrentRace(t *testing.T) {
	ctx := context.Background()
	b := mem.New()

	const (
		workers    = 16
		iterations = 50
		keySpace   = 8
	)

	var wg sync.WaitGroup
	for w := range workers {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := range iterations {
				key := fmt.Sprintf("objects/0%d/ff/k-%d", (id+i)%keySpace, (id+i)%keySpace)
				payload := fmt.Sprintf("worker-%02d-iter-%03d-data", id, i)

				switch (id + i) % 4 {
				case 0:
					if err := b.Put(ctx, key, strings.NewReader(payload), int64(len(payload)), map[string]string{
						objectstore.RemoteMetaSHA256Key: "deadbeef",
					}); err != nil {
						t.Errorf("Put(%q) error = %v", key, err)
					}
				case 1:
					_, err := b.Head(ctx, key)
					if err != nil && !errors.Is(err, objectstore.ErrNotFound) {
						t.Errorf("Head(%q) unexpected error = %v", key, err)
					}
				case 2:
					rc, err := b.GetRange(ctx, key, 0, 16)
					if err != nil {
						if !errors.Is(err, objectstore.ErrNotFound) && !errors.Is(err, objectstore.ErrOutOfRange) {
							t.Errorf("GetRange(%q) unexpected error = %v", key, err)
						}
						continue
					}
					if _, err := io.ReadAll(rc); err != nil {
						t.Errorf("ReadAll(%q) error = %v", key, err)
					}
					_ = rc.Close()
				case 3:
					if err := b.Delete(ctx, key); err != nil {
						t.Errorf("Delete(%q) error = %v", key, err)
					}
				}
				_ = b.Stats()
			}
		}(w)
	}
	wg.Wait()

	stats := b.Stats()
	total := stats.PutCalls + stats.HeadCalls + stats.GetRangeCalls + stats.DeleteCalls
	if total != workers*iterations {
		t.Fatalf("total calls = %d, want %d (stats=%+v)", total, workers*iterations, stats)
	}
}
