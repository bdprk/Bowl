package objectstore

import (
	"bytes"
	"errors"
	"slices"
	"testing"
)

func TestChunkBitmapZeroSize(t *testing.T) {
	for _, tc := range []struct {
		name string
		make func() (*chunkBitmap, error)
	}{
		{name: "empty", make: func() (*chunkBitmap, error) { return newEmptyChunkBitmap(0, MinChunkSize) }},
		{name: "full", make: func() (*chunkBitmap, error) { return newFullChunkBitmap(0, MinChunkSize) }},
		{name: "from_nil_bytes", make: func() (*chunkBitmap, error) { return chunkBitmapFromBytes(0, MinChunkSize, nil) }},
		{name: "from_empty_bytes", make: func() (*chunkBitmap, error) { return chunkBitmapFromBytes(0, MinChunkSize, []byte{}) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bm, err := tc.make()
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if bm.NumChunks() != 0 {
				t.Fatalf("NumChunks() = %d, want 0", bm.NumChunks())
			}
			if !bm.IsFull() {
				t.Fatal("IsFull() = false, want true")
			}
			if bm.CacheState() != CacheFull {
				t.Fatalf("CacheState() = %q, want %q", bm.CacheState(), CacheFull)
			}
			if bm.CachedBytes() != 0 {
				t.Fatalf("CachedBytes() = %d, want 0", bm.CachedBytes())
			}
			if bm.Has(0) || bm.Has(-1) {
				t.Fatal("Has() should be false for zero-size object")
			}
			if bm.Set(0) {
				t.Fatal("Set(0) = true, want false")
			}
			if missing := bm.MissingInRange(0, 0); len(missing) != 0 {
				t.Fatalf("MissingInRange(0, 0) = %v, want empty", missing)
			}
			raw := bm.Bytes()
			if raw == nil || len(raw) != 0 {
				t.Fatalf("Bytes() = %#v, want non-nil empty slice", raw)
			}
		})
	}
}

func TestChunkBitmapPartialTailAndStateTransitions(t *testing.T) {
	const chunkSize int64 = 100
	const size int64 = 100*9 + 37

	bm, err := newEmptyChunkBitmap(size, chunkSize)
	if err != nil {
		t.Fatalf("newEmptyChunkBitmap() error = %v", err)
	}
	if bm.NumChunks() != 10 {
		t.Fatalf("NumChunks() = %d, want 10", bm.NumChunks())
	}
	if bm.CacheState() != CacheNone {
		t.Fatalf("CacheState() = %q, want %q", bm.CacheState(), CacheNone)
	}
	if bm.ChunkLen(0) != 100 || bm.ChunkLen(8) != 100 || bm.ChunkLen(9) != 37 || bm.ChunkLen(10) != 0 || bm.ChunkLen(-1) != 0 {
		t.Fatalf("unexpected ChunkLen values: %d %d %d %d %d", bm.ChunkLen(0), bm.ChunkLen(8), bm.ChunkLen(9), bm.ChunkLen(10), bm.ChunkLen(-1))
	}

	if !bm.Set(9) {
		t.Fatal("Set(9) = false, want true")
	}
	if bm.Set(9) {
		t.Fatal("second Set(9) = true, want false")
	}
	if bm.CachedBytes() != 37 {
		t.Fatalf("CachedBytes() = %d, want 37", bm.CachedBytes())
	}
	if bm.CacheState() != CachePartial {
		t.Fatalf("CacheState() = %q, want %q", bm.CacheState(), CachePartial)
	}

	if !bm.Set(0) || !bm.Set(7) || !bm.Set(8) {
		t.Fatal("Set() failed for valid chunks")
	}
	if bm.CachedBytes() != 337 {
		t.Fatalf("CachedBytes() = %d, want 337", bm.CachedBytes())
	}

	wantMissing := []int{1, 2, 3, 4, 5, 6}
	if got := bm.MissingInRange(0, 9); !slices.Equal(got, wantMissing) {
		t.Fatalf("MissingInRange(0, 9) = %v, want %v", got, wantMissing)
	}
	if got := bm.MissingInRange(5, 9); !slices.Equal(got, []int{5, 6}) {
		t.Fatalf("MissingInRange(5, 9) = %v, want [5 6]", got)
	}
	if got := bm.MissingInRange(8, 9); len(got) != 0 {
		t.Fatalf("MissingInRange(8, 9) = %v, want empty", got)
	}

	clone := bm.Clone()
	raw := bm.Bytes()
	raw[0] ^= 0xff
	if bytes.Equal(bm.Bytes(), raw) {
		t.Fatal("mutating Bytes() output mutated bitmap")
	}

	restored, err := chunkBitmapFromBytes(size, chunkSize, clone.Bytes())
	if err != nil {
		t.Fatalf("chunkBitmapFromBytes() error = %v", err)
	}
	if restored.CachedBytes() != 337 || !bytes.Equal(restored.Bytes(), bm.Bytes()) {
		t.Fatalf("restored bitmap mismatch: bytes=%x cached=%d", restored.Bytes(), restored.CachedBytes())
	}

	other, err := newEmptyChunkBitmap(size, chunkSize)
	if err != nil {
		t.Fatalf("newEmptyChunkBitmap() error = %v", err)
	}
	for _, idx := range wantMissing {
		other.Set(idx)
	}
	if err := bm.Merge(other); err != nil {
		t.Fatalf("Merge() error = %v", err)
	}
	if !bm.IsFull() || bm.CacheState() != CacheFull || bm.CachedBytes() != size {
		t.Fatalf("after Merge: full=%v state=%q cached=%d want=%d", bm.IsFull(), bm.CacheState(), bm.CachedBytes(), size)
	}

	full, err := newFullChunkBitmap(size, chunkSize)
	if err != nil {
		t.Fatalf("newFullChunkBitmap() error = %v", err)
	}
	if !bytes.Equal(bm.Bytes(), full.Bytes()) {
		t.Fatalf("merged full bytes %x != newFullChunkBitmap bytes %x", bm.Bytes(), full.Bytes())
	}
}

func TestChunkBitmapErrors(t *testing.T) {
	if _, err := newEmptyChunkBitmap(-1, 100); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("negative size err = %v, want ErrInvalidInput", err)
	}
	if _, err := newEmptyChunkBitmap(100, 0); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("zero chunkSize err = %v, want ErrInvalidInput", err)
	}
	if _, err := chunkBitmapFromBytes(100, 50, []byte{0, 0}); !errors.Is(err, ErrIntegrityMismatch) {
		t.Fatalf("wrong byte length err = %v, want ErrIntegrityMismatch", err)
	}

	a, _ := newEmptyChunkBitmap(100, 50)
	b, _ := newEmptyChunkBitmap(200, 50)
	if err := a.Merge(b); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("Merge incompatible err = %v, want ErrInvalidInput", err)
	}
}
