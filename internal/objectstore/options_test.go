package objectstore_test

import (
	"errors"
	"path/filepath"
	"testing"

	"github.com/starsrc/bowl/internal/objectstore"
)

func TestBoolPtr(t *testing.T) {
	pt := objectstore.BoolPtr(true)
	pf := objectstore.BoolPtr(false)
	if pt == nil || !*pt {
		t.Fatalf("BoolPtr(true) = %v, want *true", pt)
	}
	if pf == nil || *pf {
		t.Fatalf("BoolPtr(false) = %v, want *false", pf)
	}
	if pt == pf {
		t.Fatal("BoolPtr calls returned identical pointer")
	}
}

func TestOptionsNormalize(t *testing.T) {
	t.Run("defaults", func(t *testing.T) {
		norm, err := (objectstore.Options{
			DataDir: "/var/lib/bowl/",
		}).Normalize()
		if err != nil {
			t.Fatalf("Normalize() error = %v", err)
		}
		if norm.DataDir != filepath.Clean("/var/lib/bowl/") {
			t.Fatalf("DataDir = %q, want %q", norm.DataDir, filepath.Clean("/var/lib/bowl/"))
		}
		if norm.ChunkSize != objectstore.DefaultChunkSize {
			t.Fatalf("ChunkSize = %d, want %d", norm.ChunkSize, objectstore.DefaultChunkSize)
		}
		if norm.MaxObjectSize != objectstore.DefaultMaxObjectSize {
			t.Fatalf("MaxObjectSize = %d, want %d", norm.MaxObjectSize, objectstore.DefaultMaxObjectSize)
		}
		if norm.MaxReadConcurrency != objectstore.DefaultMaxReadConcurrency {
			t.Fatalf("MaxReadConcurrency = %d, want %d", norm.MaxReadConcurrency, objectstore.DefaultMaxReadConcurrency)
		}
		if norm.MaxOpenFiles != objectstore.DefaultMaxOpenFiles {
			t.Fatalf("MaxOpenFiles = %d, want %d", norm.MaxOpenFiles, objectstore.DefaultMaxOpenFiles)
		}
		if norm.SyncOnWrite == nil || !*norm.SyncOnWrite {
			t.Fatalf("SyncOnWrite = %v, want *true", norm.SyncOnWrite)
		}
	})

	t.Run("explicit_values_and_pointer_isolation", func(t *testing.T) {
		syncFlag := false
		norm, err := (objectstore.Options{
			DataDir:            "/tmp/bowl-store",
			ChunkSize:          objectstore.MinChunkSize,
			MaxObjectSize:      8 << 20,
			MaxReadConcurrency: 16,
			MaxOpenFiles:       256,
			SyncOnWrite:        &syncFlag,
		}).Normalize()
		if err != nil {
			t.Fatalf("Normalize() error = %v", err)
		}
		syncFlag = true
		if norm.ChunkSize != objectstore.MinChunkSize {
			t.Fatalf("ChunkSize = %d, want %d", norm.ChunkSize, objectstore.MinChunkSize)
		}
		if norm.MaxObjectSize != 8<<20 {
			t.Fatalf("MaxObjectSize = %d, want %d", norm.MaxObjectSize, 8<<20)
		}
		if norm.MaxReadConcurrency != 16 {
			t.Fatalf("MaxReadConcurrency = %d, want 16", norm.MaxReadConcurrency)
		}
		if norm.MaxOpenFiles != 256 {
			t.Fatalf("MaxOpenFiles = %d, want 256", norm.MaxOpenFiles)
		}
		if norm.SyncOnWrite == nil || *norm.SyncOnWrite {
			t.Fatalf("SyncOnWrite was mutated via caller pointer: got %v, want *false", norm.SyncOnWrite)
		}

		normMax, err := (objectstore.Options{
			DataDir:   "/tmp/bowl-store",
			ChunkSize: objectstore.MaxChunkSize,
		}).Normalize()
		if err != nil {
			t.Fatalf("Normalize(MaxChunkSize) error = %v", err)
		}
		if normMax.ChunkSize != objectstore.MaxChunkSize {
			t.Fatalf("ChunkSize = %d, want %d", normMax.ChunkSize, objectstore.MaxChunkSize)
		}
	})

	invalidCases := []struct {
		name string
		opts objectstore.Options
	}{
		{name: "empty_data_dir", opts: objectstore.Options{}},
		{name: "whitespace_data_dir", opts: objectstore.Options{DataDir: "   \t\n "}},
		{name: "negative_chunk_size", opts: objectstore.Options{DataDir: "/tmp/x", ChunkSize: -1}},
		{name: "chunk_size_below_min", opts: objectstore.Options{DataDir: "/tmp/x", ChunkSize: objectstore.MinChunkSize - 1}},
		{name: "chunk_size_above_max", opts: objectstore.Options{DataDir: "/tmp/x", ChunkSize: objectstore.MaxChunkSize + 1}},
		{name: "negative_max_object_size", opts: objectstore.Options{DataDir: "/tmp/x", MaxObjectSize: -1}},
		{name: "negative_max_read_concurrency", opts: objectstore.Options{DataDir: "/tmp/x", MaxReadConcurrency: -1}},
		{name: "negative_max_open_files", opts: objectstore.Options{DataDir: "/tmp/x", MaxOpenFiles: -1}},
	}

	for _, tc := range invalidCases {
		t.Run("invalid/"+tc.name, func(t *testing.T) {
			if _, err := tc.opts.Normalize(); !errors.Is(err, objectstore.ErrInvalidInput) {
				t.Fatalf("Normalize() error = %v, want ErrInvalidInput", err)
			}
		})
	}
}
