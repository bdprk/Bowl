package objectstore_test

import (
	"bytes"
	"context"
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
		if objectstore.MinObjectSize != objectstore.MinChunkSize {
			t.Fatalf("MinObjectSize = %d, want %d", objectstore.MinObjectSize, objectstore.MinChunkSize)
		}
		if objectstore.MinWriteBufferSize != objectstore.MinChunkSize {
			t.Fatalf("MinWriteBufferSize = %d, want %d", objectstore.MinWriteBufferSize, objectstore.MinChunkSize)
		}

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
		if norm.WriteBufferSize != objectstore.DefaultWriteBufferSize {
			t.Fatalf("WriteBufferSize = %d, want %d", norm.WriteBufferSize, objectstore.DefaultWriteBufferSize)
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

	t.Run("write_buffer_clamped_to_max_object_size", func(t *testing.T) {
		normMin, err := (objectstore.Options{
			DataDir:       "/tmp/bowl-min",
			MaxObjectSize: objectstore.MinObjectSize,
		}).Normalize()
		if err != nil {
			t.Fatalf("Normalize(MinObjectSize) error = %v", err)
		}
		if normMin.MaxObjectSize != objectstore.MinObjectSize {
			t.Fatalf("MaxObjectSize = %d, want %d", normMin.MaxObjectSize, objectstore.MinObjectSize)
		}
		if normMin.WriteBufferSize != objectstore.MinObjectSize {
			t.Fatalf("WriteBufferSize = %d, want %d", normMin.WriteBufferSize, objectstore.MinObjectSize)
		}

		normSmall, err := (objectstore.Options{
			DataDir:       "/tmp/bowl-small",
			MaxObjectSize: 256 << 10,
		}).Normalize()
		if err != nil {
			t.Fatalf("Normalize(256KiB) error = %v", err)
		}
		if normSmall.WriteBufferSize != 256<<10 {
			t.Fatalf("WriteBufferSize = %d, want %d", normSmall.WriteBufferSize, 256<<10)
		}

		normLarge, err := (objectstore.Options{
			DataDir:       "/tmp/bowl-large",
			MaxObjectSize: 8 << 20,
		}).Normalize()
		if err != nil {
			t.Fatalf("Normalize(8MiB) error = %v", err)
		}
		if normLarge.WriteBufferSize != objectstore.DefaultWriteBufferSize {
			t.Fatalf("WriteBufferSize = %d, want %d", normLarge.WriteBufferSize, objectstore.DefaultWriteBufferSize)
		}
	})

	t.Run("explicit_values_and_pointer_isolation", func(t *testing.T) {
		syncFlag := false
		norm, err := (objectstore.Options{
			DataDir:            "/tmp/bowl-store",
			ChunkSize:          objectstore.MinChunkSize,
			MaxObjectSize:      8 << 20,
			WriteBufferSize:    1 << 20,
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
		if norm.WriteBufferSize != 1<<20 {
			t.Fatalf("WriteBufferSize = %d, want %d", norm.WriteBufferSize, 1<<20)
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
			DataDir:         "/tmp/bowl-store",
			ChunkSize:       objectstore.MaxChunkSize,
			MaxObjectSize:   1 << 20,
			WriteBufferSize: 1 << 20,
		}).Normalize()
		if err != nil {
			t.Fatalf("Normalize(MaxChunkSize) error = %v", err)
		}
		if normMax.ChunkSize != objectstore.MaxChunkSize {
			t.Fatalf("ChunkSize = %d, want %d", normMax.ChunkSize, objectstore.MaxChunkSize)
		}
		if normMax.WriteBufferSize != 1<<20 {
			t.Fatalf("WriteBufferSize = %d, want %d", normMax.WriteBufferSize, 1<<20)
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
		{name: "max_object_size_below_min", opts: objectstore.Options{DataDir: "/tmp/x", MaxObjectSize: objectstore.MinObjectSize - 1}},
		{name: "max_object_size_one", opts: objectstore.Options{DataDir: "/tmp/x", MaxObjectSize: 1}},
		{name: "negative_write_buffer_size", opts: objectstore.Options{DataDir: "/tmp/x", WriteBufferSize: -1}},
		{name: "write_buffer_size_below_min", opts: objectstore.Options{DataDir: "/tmp/x", WriteBufferSize: objectstore.MinWriteBufferSize - 1}},
		{name: "write_buffer_size_above_max_object_size", opts: objectstore.Options{DataDir: "/tmp/x", MaxObjectSize: 256 << 10, WriteBufferSize: (256 << 10) + 1}},
		{name: "write_buffer_size_above_default_max_object_size", opts: objectstore.Options{DataDir: "/tmp/x", WriteBufferSize: objectstore.DefaultMaxObjectSize + 1}},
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

func TestPutOptionWithNewObjectAndNil(t *testing.T) {
	if objectstore.WithNewObject() == nil {
		t.Fatal("WithNewObject() returned nil")
	}

	st, err := objectstore.Open(objectstore.Options{
		DataDir:     t.TempDir(),
		ChunkSize:   objectstore.MinChunkSize,
		SyncOnWrite: objectstore.BoolPtr(false),
	})
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	defer func() {
		_ = st.Close()
	}()

	ctx := context.Background()
	ext1, err := st.Put(ctx, bytes.NewReader([]byte("alpha")), nil)
	if err != nil {
		t.Fatalf("Put(1, nil) error = %v", err)
	}
	if len(ext1) != 1 || ext1[0].Offset != 0 || ext1[0].Length != 5 {
		t.Fatalf("Put(1, nil) = %+v, want single extent [0,5)", ext1)
	}

	ext2, err := st.Put(ctx, bytes.NewReader([]byte("beta")), nil, nil)
	if err != nil {
		t.Fatalf("Put(2, nil, nil) error = %v", err)
	}
	if len(ext2) != 1 || ext2[0].Key != ext1[0].Key || ext2[0].Offset != 5 || ext2[0].Length != 4 {
		t.Fatalf("Put(2, nil, nil) = %+v, want appended extent on key %q at offset 5", ext2, ext1[0].Key)
	}

	ext3, err := st.Put(ctx, bytes.NewReader([]byte("gamma")), nil, objectstore.WithNewObject(), nil)
	if err != nil {
		t.Fatalf("Put(3, WithNewObject) error = %v", err)
	}
	if len(ext3) != 1 || ext3[0].Key == ext1[0].Key || ext3[0].Offset != 0 || ext3[0].Length != 5 {
		t.Fatalf("Put(3, WithNewObject) = %+v, want fresh object at offset 0", ext3)
	}
}
