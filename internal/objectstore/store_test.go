package objectstore_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"math"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/starsrc/bowl/internal/objectstore"
	"github.com/starsrc/bowl/internal/objectstore/pgtest"
)

func makePattern(size int, seed byte) []byte {
	data := make([]byte, size)
	for i := range data {
		data[i] = byte((i*31 + int(seed)*17 + i/257 + 7) & 0xff)
	}
	return data
}

func assertObjectBytes(t *testing.T, ctx context.Context, st objectstore.Store, key objectstore.ObjectKey, want []byte) {
	t.Helper()
	got := make([]byte, len(want))
	n, err := st.ReadAt(ctx, key, got, 0)
	if err != nil || n != len(want) || !bytes.Equal(got, want) {
		t.Fatalf("ReadAt(%s) = (%d, %v), match=%v, want %d bytes", key, n, err, bytes.Equal(got, want), len(want))
	}
}

func newTestStore(t *testing.T, opts objectstore.Options) objectstore.Store {
	t.Helper()
	if opts.DB == nil {
		opts.DB = pgtest.OpenPool(t)
	}
	if opts.DataDir == "" {
		opts.DataDir = t.TempDir()
	}
	st, err := objectstore.New(context.Background(), opts)
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	return st
}

func countObjectFiles(t *testing.T, dataDir string) int {
	t.Helper()
	count := 0
	err := filepath.WalkDir(filepath.Join(dataDir, "objects"), func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if !d.IsDir() {
			count++
		}
		return nil
	})
	if err != nil {
		t.Fatalf("WalkDir(objects) error = %v", err)
	}
	return count
}

func countObjectRows(t *testing.T, ctx context.Context, pool *pgxpool.Pool) int {
	t.Helper()
	var count int
	if err := pool.QueryRow(ctx, `SELECT COUNT(*) FROM objectstore.objects`).Scan(&count); err != nil {
		t.Fatalf("count objectstore.objects error = %v", err)
	}
	return count
}

type cancelAfterNReader struct {
	data   []byte
	offset int
	limit  int
	cancel context.CancelFunc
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
	if r.cancel != nil && r.offset >= r.limit {
		r.cancel()
		r.cancel = nil
	}
	return n, nil
}

type errAfterNReader struct {
	data   []byte
	offset int
	limit  int
	err    error
}

func (r *errAfterNReader) Read(p []byte) (int, error) {
	if r.offset >= r.limit {
		return 0, r.err
	}
	rem := min(r.limit-r.offset, len(p))
	n := copy(p[:rem], r.data[r.offset:r.offset+rem])
	r.offset += n
	return n, nil
}

type zeroProgressReader struct{}

func (zeroProgressReader) Read(p []byte) (int, error) {
	return 0, nil
}

type stubReadStore struct {
	objects  map[objectstore.ObjectKey][]byte
	zeroRead bool
}

func (s *stubReadStore) Put(ctx context.Context, payload io.Reader) ([]objectstore.Extent, error) {
	return nil, errors.New("not implemented")
}

func (s *stubReadStore) Stat(ctx context.Context, key objectstore.ObjectKey) (objectstore.ObjectMeta, error) {
	data, ok := s.objects[key]
	if !ok {
		return objectstore.ObjectMeta{}, objectstore.ErrNotFound
	}
	return objectstore.ObjectMeta{Key: key, Size: int64(len(data))}, nil
}

func (s *stubReadStore) ReadAt(ctx context.Context, key objectstore.ObjectKey, dst []byte, off int64) (int, error) {
	if s.zeroRead {
		return 0, nil
	}
	data, ok := s.objects[key]
	if !ok {
		return 0, objectstore.ErrNotFound
	}
	if off < 0 {
		return 0, objectstore.ErrOutOfRange
	}
	if len(dst) == 0 {
		return 0, nil
	}
	if off >= int64(len(data)) {
		return 0, io.EOF
	}
	n := copy(dst, data[off:])
	if n < len(dst) {
		return n, io.EOF
	}
	return n, nil
}

func (s *stubReadStore) Delete(ctx context.Context, key objectstore.ObjectKey) error {
	delete(s.objects, key)
	return nil
}

func TestOptionsNormalize(t *testing.T) {
	badCases := []struct {
		name string
		opts objectstore.Options
	}{
		{name: "empty_dir", opts: objectstore.Options{}},
		{name: "whitespace_dir", opts: objectstore.Options{DataDir: "   \t\n  "}},
		{name: "negative_max_size", opts: objectstore.Options{DataDir: "/tmp/store", MaxObjectSize: -1}},
		{name: "below_min_max_size", opts: objectstore.Options{DataDir: "/tmp/store", MaxObjectSize: objectstore.MinObjectSize - 1}},
		{name: "negative_read_cache_size", opts: objectstore.Options{DataDir: "/tmp/store", ReadCacheSize: -1}},
	}
	for _, tc := range badCases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := tc.opts.Normalize(); !errors.Is(err, objectstore.ErrInvalidInput) {
				t.Fatalf("Normalize() error = %v, want ErrInvalidInput", err)
			}
		})
	}

	norm, err := (objectstore.Options{
		DataDir: "/tmp/bowl//sub/../data/",
	}).Normalize()
	if err != nil {
		t.Fatalf("Normalize(defaults) error = %v", err)
	}
	if norm.DataDir != filepath.Clean("/tmp/bowl/data") {
		t.Fatalf("DataDir = %q, want %q", norm.DataDir, filepath.Clean("/tmp/bowl/data"))
	}
	if norm.MaxObjectSize != objectstore.DefaultMaxObjectSize {
		t.Fatalf("MaxObjectSize = %d, want %d", norm.MaxObjectSize, objectstore.DefaultMaxObjectSize)
	}
	if norm.ReadCacheSize != objectstore.DefaultReadCacheSize {
		t.Fatalf("ReadCacheSize = %d, want %d", norm.ReadCacheSize, objectstore.DefaultReadCacheSize)
	}

	minNorm, err := (objectstore.Options{
		DataDir:       "/tmp/bowl",
		MaxObjectSize: objectstore.MinObjectSize,
		ReadCacheSize: 8,
		SkipMigrate:   true,
	}).Normalize()
	if err != nil {
		t.Fatalf("Normalize(min) error = %v", err)
	}
	if minNorm.MaxObjectSize != objectstore.MinObjectSize || minNorm.ReadCacheSize != 8 || !minNorm.SkipMigrate {
		t.Fatalf("Normalize(min) = %+v", minNorm)
	}
}

func TestNewAndMigrateInvalidInputs(t *testing.T) {
	if err := objectstore.Migrate(nil, nil); !errors.Is(err, objectstore.ErrNilContext) {
		t.Fatalf("Migrate(nil, nil) error = %v, want ErrNilContext", err)
	}
	if err := objectstore.Migrate(context.Background(), nil); !errors.Is(err, objectstore.ErrInvalidInput) {
		t.Fatalf("Migrate(ctx, nil) error = %v, want ErrInvalidInput", err)
	}
	if _, err := objectstore.New(nil, objectstore.Options{}); !errors.Is(err, objectstore.ErrNilContext) {
		t.Fatalf("New(nil, empty) error = %v, want ErrNilContext", err)
	}
	if _, err := objectstore.New(context.Background(), objectstore.Options{}); !errors.Is(err, objectstore.ErrInvalidInput) {
		t.Fatalf("New(empty) error = %v, want ErrInvalidInput", err)
	}
	if _, err := objectstore.New(context.Background(), objectstore.Options{DataDir: t.TempDir()}); !errors.Is(err, objectstore.ErrInvalidInput) {
		t.Fatalf("New(nil DB) error = %v, want ErrInvalidInput", err)
	}
	if _, err := objectstore.New(context.Background(), objectstore.Options{
		DataDir:       t.TempDir(),
		MaxObjectSize: 1024,
	}); !errors.Is(err, objectstore.ErrInvalidInput) {
		t.Fatalf("New(small MaxObjectSize) error = %v, want ErrInvalidInput", err)
	}
}

func TestNewSkipMigrateAndValidationWithPG(t *testing.T) {
	ctx := context.Background()
	pool := pgtest.OpenPool(t)
	dir := t.TempDir()

	if _, err := objectstore.New(ctx, objectstore.Options{
		DB:            pool,
		DataDir:       "",
		MaxObjectSize: objectstore.MinObjectSize,
	}); !errors.Is(err, objectstore.ErrInvalidInput) {
		t.Fatalf("New(empty dir) error = %v, want ErrInvalidInput", err)
	}
	if _, err := objectstore.New(ctx, objectstore.Options{
		DB:            pool,
		DataDir:       dir,
		MaxObjectSize: 1024,
	}); !errors.Is(err, objectstore.ErrInvalidInput) {
		t.Fatalf("New(small MaxObjectSize) error = %v, want ErrInvalidInput", err)
	}

	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := objectstore.New(canceled, objectstore.Options{
		DB:          pool,
		DataDir:     dir,
		SkipMigrate: true,
	}); !errors.Is(err, context.Canceled) {
		t.Fatalf("New(canceled ctx) error = %v, want context.Canceled", err)
	}

	stNoMigrate, err := objectstore.New(ctx, objectstore.Options{
		DB:          pool,
		DataDir:     dir,
		SkipMigrate: true,
	})
	if err != nil {
		t.Fatalf("New(SkipMigrate=true) error = %v", err)
	}
	if _, err := stNoMigrate.Put(ctx, bytes.NewReader([]byte("x"))); err == nil {
		t.Fatalf("Put before Migrate succeeded, want error")
	}
	if got := countObjectFiles(t, dir); got != 0 {
		t.Fatalf("object files after failed Put = %d, want 0", got)
	}

	if err := objectstore.Migrate(ctx, pool); err != nil {
		t.Fatalf("Migrate() error = %v", err)
	}
	st, err := objectstore.New(ctx, objectstore.Options{
		DB:          pool,
		DataDir:     dir,
		SkipMigrate: true,
	})
	if err != nil {
		t.Fatalf("New(after Migrate, SkipMigrate=true) error = %v", err)
	}
	payload := makePattern(4096, 9)
	exts, err := st.Put(ctx, bytes.NewReader(payload))
	if err != nil || len(exts) != 1 {
		t.Fatalf("Put() = (%+v, %v), want 1 extent", exts, err)
	}
	assertObjectBytes(t, ctx, st, exts[0].Key, payload)
}

func TestAllEntryPointsNilContext(t *testing.T) {
	if err := objectstore.Migrate(nil, nil); !errors.Is(err, objectstore.ErrNilContext) {
		t.Fatalf("Migrate(nil) error = %v, want ErrNilContext", err)
	}
	if _, err := objectstore.New(nil, objectstore.Options{}); !errors.Is(err, objectstore.ErrNilContext) {
		t.Fatalf("New(nil) error = %v, want ErrNilContext", err)
	}
	stub := &stubReadStore{}
	if _, err := objectstore.ReadExtents(nil, stub, nil, nil, 0); !errors.Is(err, objectstore.ErrNilContext) {
		t.Fatalf("ReadExtents(nil) error = %v, want ErrNilContext", err)
	}
	if _, err := objectstore.NewExtentReader(nil, stub, nil); !errors.Is(err, objectstore.ErrNilContext) {
		t.Fatalf("NewExtentReader(nil) error = %v, want ErrNilContext", err)
	}

	st := newTestStore(t, objectstore.Options{})
	if _, err := st.Put(nil, bytes.NewReader([]byte("a"))); !errors.Is(err, objectstore.ErrNilContext) {
		t.Fatalf("Put(nil) error = %v, want ErrNilContext", err)
	}
	if _, err := st.Stat(nil, "any-key"); !errors.Is(err, objectstore.ErrNilContext) {
		t.Fatalf("Stat(nil) error = %v, want ErrNilContext", err)
	}
	if _, err := st.ReadAt(nil, "any-key", make([]byte, 4), 0); !errors.Is(err, objectstore.ErrNilContext) {
		t.Fatalf("ReadAt(nil) error = %v, want ErrNilContext", err)
	}
	if err := st.Delete(nil, "any-key"); !errors.Is(err, objectstore.ErrNilContext) {
		t.Fatalf("Delete(nil) error = %v, want ErrNilContext", err)
	}
}

func TestExtentsUnit(t *testing.T) {
	if sz, err := objectstore.ExtentsSize(nil); err != nil || sz != 0 {
		t.Fatalf("ExtentsSize(nil) = (%d, %v), want (0, nil)", sz, err)
	}
	if sz, err := objectstore.ExtentsSize([]objectstore.Extent{}); err != nil || sz != 0 {
		t.Fatalf("ExtentsSize(empty) = (%d, %v), want (0, nil)", sz, err)
	}

	valid := []objectstore.Extent{
		{Key: "obj-a", Offset: 0, Length: 0},
		{Key: "obj-a", Offset: 10, Length: 50},
		{Key: "obj-b", Offset: 0, Length: 25},
	}
	if sz, err := objectstore.ExtentsSize(valid); err != nil || sz != 75 {
		t.Fatalf("ExtentsSize(valid) = (%d, %v), want (75, nil)", sz, err)
	}

	badCases := []struct {
		name string
		exts []objectstore.Extent
	}{
		{name: "empty_key", exts: []objectstore.Extent{{Key: "", Offset: 0, Length: 1}}},
		{name: "invalid_key", exts: []objectstore.Extent{{Key: "bad/key", Offset: 0, Length: 1}}},
		{name: "negative_offset", exts: []objectstore.Extent{{Key: "obj-a", Offset: -1, Length: 1}}},
		{name: "negative_length", exts: []objectstore.Extent{{Key: "obj-a", Offset: 0, Length: -1}}},
		{name: "range_overflow", exts: []objectstore.Extent{{Key: "obj-a", Offset: math.MaxInt64 - 5, Length: 10}}},
		{name: "total_overflow", exts: []objectstore.Extent{
			{Key: "obj-a", Offset: 0, Length: math.MaxInt64/2 + 10},
			{Key: "obj-b", Offset: 0, Length: math.MaxInt64/2 + 10},
		}},
	}
	for _, tc := range badCases {
		if _, err := objectstore.ExtentsSize(tc.exts); !errors.Is(err, objectstore.ErrInvalidInput) {
			t.Fatalf("ExtentsSize(%s) error = %v, want ErrInvalidInput", tc.name, err)
		}
	}

	pA := makePattern(1000, 1)
	pB := makePattern(1500, 2)
	pC := makePattern(800, 3)
	stub := &stubReadStore{
		objects: map[objectstore.ObjectKey][]byte{
			"obj-a": pA,
			"obj-b": pB,
			"obj-c": pC,
		},
	}

	exts := []objectstore.Extent{
		{Key: "obj-a", Offset: 0, Length: 0},
		{Key: "obj-a", Offset: 100, Length: 400},
		{Key: "obj-b", Offset: 0, Length: 0},
		{Key: "obj-b", Offset: 200, Length: 600},
		{Key: "obj-c", Offset: 50, Length: 300},
	}
	want := append(append(append([]byte(nil), pA[100:500]...), pB[200:800]...), pC[50:350]...)
	ctx := context.Background()

	extsCopy := append([]objectstore.Extent(nil), exts...)
	reader, err := objectstore.NewExtentReader(ctx, stub, extsCopy)
	if err != nil {
		t.Fatalf("NewExtentReader() error = %v", err)
	}
	extsCopy[1].Length = 1
	if reader.Size() != int64(len(want)) {
		t.Fatalf("ExtentReader.Size() = %d, want %d", reader.Size(), len(want))
	}

	cases := []struct {
		name    string
		off     int64
		size    int
		wantN   int
		wantErr error
	}{
		{name: "full", off: 0, size: len(want), wantN: len(want)},
		{name: "cross_1", off: 350, size: 150, wantN: 150},
		{name: "cross_all", off: 200, size: 950, wantN: 950},
		{name: "past_eof", off: int64(len(want) - 50), size: 200, wantN: 50, wantErr: io.EOF},
		{name: "at_eof", off: int64(len(want)), size: 16, wantN: 0, wantErr: io.EOF},
		{name: "empty_dst", off: int64(len(want) + 10), size: 0, wantN: 0},
	}
	for _, tc := range cases {
		var buf1, buf2 []byte
		if tc.size > 0 {
			buf1 = make([]byte, tc.size)
			buf2 = make([]byte, tc.size)
		}
		n1, err1 := objectstore.ReadExtents(ctx, stub, exts, buf1, tc.off)
		if n1 != tc.wantN || !errors.Is(err1, tc.wantErr) {
			t.Fatalf("ReadExtents(%s) = (%d, %v), want (%d, %v)", tc.name, n1, err1, tc.wantN, tc.wantErr)
		}
		if tc.wantN > 0 && !bytes.Equal(buf1[:n1], want[tc.off:tc.off+int64(n1)]) {
			t.Fatalf("ReadExtents(%s) mismatch", tc.name)
		}

		n2, err2 := reader.ReadAt(buf2, tc.off)
		if n2 != tc.wantN || !errors.Is(err2, tc.wantErr) {
			t.Fatalf("ExtentReader.ReadAt(%s) = (%d, %v), want (%d, %v)", tc.name, n2, err2, tc.wantN, tc.wantErr)
		}
		if tc.wantN > 0 && !bytes.Equal(buf2[:n2], want[tc.off:tc.off+int64(n2)]) {
			t.Fatalf("ExtentReader.ReadAt(%s) mismatch", tc.name)
		}
	}

	sec := io.NewSectionReader(reader, 350, 700)
	secGot, err := io.ReadAll(sec)
	if err != nil || !bytes.Equal(secGot, want[350:1050]) {
		t.Fatalf("SectionReader = (len=%d, err=%v)", len(secGot), err)
	}

	if _, err := objectstore.NewExtentReader(nil, stub, nil); !errors.Is(err, objectstore.ErrNilContext) {
		t.Fatalf("NewExtentReader(nil ctx) error = %v, want ErrNilContext", err)
	}
	if _, err := objectstore.ReadExtents(nil, stub, exts, make([]byte, 4), 0); !errors.Is(err, objectstore.ErrNilContext) {
		t.Fatalf("ReadExtents(nil ctx) error = %v, want ErrNilContext", err)
	}

	emptyReader, err := objectstore.NewExtentReader(ctx, stub, nil)
	if err != nil || emptyReader.Size() != 0 {
		t.Fatalf("NewExtentReader(empty) = (%+v, %v)", emptyReader, err)
	}
	if n, err := emptyReader.ReadAt(make([]byte, 4), 0); n != 0 || !errors.Is(err, io.EOF) {
		t.Fatalf("emptyReader.ReadAt = (%d, %v), want (0, io.EOF)", n, err)
	}

	var nilReader *objectstore.ExtentReader
	if nilReader.Size() != 0 {
		t.Fatalf("nilReader.Size() = %d, want 0", nilReader.Size())
	}
	if _, err := nilReader.ReadAt(make([]byte, 4), 0); !errors.Is(err, objectstore.ErrInvalidInput) {
		t.Fatalf("nilReader.ReadAt error = %v, want ErrInvalidInput", err)
	}
	if _, err := objectstore.ReadExtents(ctx, nil, exts, make([]byte, 4), 0); !errors.Is(err, objectstore.ErrInvalidInput) {
		t.Fatalf("ReadExtents(nil store) error = %v, want ErrInvalidInput", err)
	}
	if _, err := objectstore.ReadExtents(ctx, stub, exts, make([]byte, 4), -1); !errors.Is(err, objectstore.ErrOutOfRange) {
		t.Fatalf("ReadExtents(off=-1) error = %v, want ErrOutOfRange", err)
	}
	if _, err := objectstore.NewExtentReader(ctx, nil, exts); !errors.Is(err, objectstore.ErrInvalidInput) {
		t.Fatalf("NewExtentReader(nil store) error = %v, want ErrInvalidInput", err)
	}
	if _, err := reader.ReadAt(make([]byte, 4), -1); !errors.Is(err, objectstore.ErrOutOfRange) {
		t.Fatalf("reader.ReadAt(off=-1) error = %v, want ErrOutOfRange", err)
	}

	canceledCtx, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := objectstore.ReadExtents(canceledCtx, stub, exts, make([]byte, 4), 0); !errors.Is(err, context.Canceled) {
		t.Fatalf("ReadExtents(canceled) error = %v, want context.Canceled", err)
	}
	canceledReader, err := objectstore.NewExtentReader(canceledCtx, stub, exts)
	if err != nil {
		t.Fatalf("NewExtentReader(canceled) error = %v", err)
	}
	if _, err := canceledReader.ReadAt(make([]byte, 4), 0); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceledReader.ReadAt error = %v, want context.Canceled", err)
	}

	truncated := []objectstore.Extent{{Key: "obj-c", Offset: 0, Length: int64(len(pC) + 50)}}
	if _, err := objectstore.ReadExtents(ctx, stub, truncated, make([]byte, len(pC)+50), 0); !errors.Is(err, objectstore.ErrIntegrityMismatch) {
		t.Fatalf("ReadExtents(truncated) error = %v, want ErrIntegrityMismatch", err)
	}

	zeroStub := &stubReadStore{objects: stub.objects, zeroRead: true}
	if _, err := objectstore.ReadExtents(ctx, zeroStub, exts[:2], make([]byte, 16), 0); !errors.Is(err, objectstore.ErrIntegrityMismatch) {
		t.Fatalf("ReadExtents(zero read) error = %v, want ErrIntegrityMismatch", err)
	}
}

func TestNewSpecialCharsInDataDir(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "bowl store #1")
	st := newTestStore(t, objectstore.Options{DataDir: dir})
	ctx := context.Background()

	payload := makePattern(4096, 7)
	exts, err := st.Put(ctx, bytes.NewReader(payload))
	if err != nil {
		t.Fatalf("Put() error = %v", err)
	}
	if len(exts) != 1 || exts[0].Offset != 0 || exts[0].Length != int64(len(payload)) {
		t.Fatalf("Put() extents = %+v", exts)
	}
	got := make([]byte, len(payload))
	if n, err := objectstore.ReadExtents(ctx, st, exts, got, 0); err != nil || n != len(payload) || !bytes.Equal(got, payload) {
		t.Fatalf("ReadExtents() = (%d, %v), match=%v", n, err, bytes.Equal(got, payload))
	}
}

func TestPutVariants(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	pool := pgtest.OpenPool(t)
	const maxObjSize int64 = 128 << 10
	st := newTestStore(t, objectstore.Options{
		DB:            pool,
		DataDir:       dir,
		MaxObjectSize: maxObjSize,
	})

	if exts, err := st.Put(ctx, bytes.NewReader(nil)); err != nil || exts != nil {
		t.Fatalf("Put(empty) = (%+v, %v), want (nil, nil)", exts, err)
	}
	if got := countObjectFiles(t, dir); got != 0 {
		t.Fatalf("object file count after zero-byte Put = %d, want 0", got)
	}
	if got := countObjectRows(t, ctx, pool); got != 0 {
		t.Fatalf("object row count after zero-byte Put = %d, want 0", got)
	}

	sizes := []int{1, 100, 4096, 32768, 70000}
	seenKeys := make(map[objectstore.ObjectKey]struct{}, len(sizes))
	for i, sz := range sizes {
		payload := makePattern(sz, byte(i+1))
		exts, err := st.Put(ctx, bytes.NewReader(payload))
		if err != nil {
			t.Fatalf("Put(small %d) error = %v", i, err)
		}
		if len(exts) != 1 || exts[0].Offset != 0 || exts[0].Length != int64(sz) {
			t.Fatalf("Put(small %d) extents = %+v, want 1 extent [0, +%d)", i, exts, sz)
		}
		key := exts[0].Key
		parsed, err := uuid.Parse(string(key))
		if err != nil || parsed.Version() != 7 {
			t.Fatalf("key = %q (err=%v, ver=%v), want UUIDv7", key, err, parsed.Version())
		}
		if _, dup := seenKeys[key]; dup {
			t.Fatalf("Put(small %d) reused key %q", i, key)
		}
		seenKeys[key] = struct{}{}

		meta, err := st.Stat(ctx, key)
		if err != nil || meta.Key != key || meta.Size != int64(sz) {
			t.Fatalf("Stat(%d) = (%+v, %v), want size=%d", i, meta, err, sz)
		}
		assertObjectBytes(t, ctx, st, key, payload)
	}
	if got := countObjectFiles(t, dir); got != len(sizes) {
		t.Fatalf("object file count after small Puts = %d, want %d", got, len(sizes))
	}

	exactPayload := makePattern(int(maxObjSize), 20)
	exactExts, err := st.Put(ctx, bytes.NewReader(exactPayload))
	if err != nil {
		t.Fatalf("Put(exact MaxObjectSize) error = %v", err)
	}
	if len(exactExts) != 1 || exactExts[0].Offset != 0 || exactExts[0].Length != maxObjSize {
		t.Fatalf("Put(exact) extents = %+v, want 1 extent [0, +%d)", exactExts, maxObjSize)
	}
	if got := countObjectFiles(t, dir); got != len(sizes)+1 {
		t.Fatalf("object file count after exact Put = %d, want %d", got, len(sizes)+1)
	}
	assertObjectBytes(t, ctx, st, exactExts[0].Key, exactPayload)

	oversized := makePattern(int(maxObjSize)*2+int(maxObjSize)/2, 21)
	overExts, err := st.Put(ctx, bytes.NewReader(oversized))
	if err != nil {
		t.Fatalf("Put(2.5x MaxObjectSize) error = %v", err)
	}
	wantLens := []int64{maxObjSize, maxObjSize, maxObjSize / 2}
	if len(overExts) != len(wantLens) {
		t.Fatalf("Put(2.5x) len(extents) = %d, want %d", len(overExts), len(wantLens))
	}
	for i, ext := range overExts {
		if ext.Offset != 0 || ext.Length != wantLens[i] {
			t.Fatalf("overExts[%d] = %+v, want offset=0 length=%d", i, ext, wantLens[i])
		}
		meta, err := st.Stat(ctx, ext.Key)
		if err != nil || meta.Size != wantLens[i] {
			t.Fatalf("Stat(overExts[%d]) = (%+v, %v), want size=%d", i, meta, err, wantLens[i])
		}
		start := int64(i) * maxObjSize
		assertObjectBytes(t, ctx, st, ext.Key, oversized[start:start+wantLens[i]])
	}

	gotOver := make([]byte, len(oversized))
	if n, err := objectstore.ReadExtents(ctx, st, overExts, gotOver, 0); err != nil || n != len(oversized) || !bytes.Equal(gotOver, oversized) {
		t.Fatalf("ReadExtents(2.5x) = (%d, %v), match=%v", n, err, bytes.Equal(gotOver, oversized))
	}

	reader, err := objectstore.NewExtentReader(ctx, st, overExts)
	if err != nil {
		t.Fatalf("NewExtentReader(2.5x) error = %v", err)
	}
	if reader.Size() != int64(len(oversized)) {
		t.Fatalf("ExtentReader.Size() = %d, want %d", reader.Size(), len(oversized))
	}
	gotReader := make([]byte, len(oversized))
	if n, err := reader.ReadAt(gotReader, 0); err != nil || n != len(oversized) || !bytes.Equal(gotReader, oversized) {
		t.Fatalf("ExtentReader.ReadAt(2.5x) = (%d, %v), match=%v", n, err, bytes.Equal(gotReader, oversized))
	}

	totalExpected := len(sizes) + 1 + len(wantLens)
	if got := countObjectFiles(t, dir); got != totalExpected {
		t.Fatalf("total object files = %d, want %d", got, totalExpected)
	}
	if got := countObjectRows(t, ctx, pool); got != totalExpected {
		t.Fatalf("total object rows = %d, want %d", got, totalExpected)
	}
}

func TestHighConcurrencyPutContinuity(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	pool := pgtest.OpenPool(t)
	const maxObjSize int64 = objectstore.MinObjectSize
	st := newTestStore(t, objectstore.Options{
		DB:            pool,
		DataDir:       dir,
		MaxObjectSize: maxObjSize,
	})

	const workers = 16
	type workerResult struct {
		payload []byte
		extents []objectstore.Extent
		err     error
	}
	results := make([]workerResult, workers)
	start := make(chan struct{})
	var wg sync.WaitGroup

	for i := range workers {
		size := int(maxObjSize)*2 + (i+1)*1337
		payload := makePattern(size, byte(i+10))
		wg.Add(1)
		go func(idx int, data []byte) {
			defer wg.Done()
			<-start
			exts, err := st.Put(ctx, bytes.NewReader(data))
			results[idx] = workerResult{
				payload: data,
				extents: exts,
				err:     err,
			}
		}(i, payload)
	}
	close(start)
	wg.Wait()

	allKeys := make(map[objectstore.ObjectKey]struct{})
	for i, res := range results {
		if res.err != nil {
			t.Fatalf("worker %d Put() error = %v", i, res.err)
		}
		wantChunks := int((int64(len(res.payload)) + maxObjSize - 1) / maxObjSize)
		if len(res.extents) != wantChunks {
			t.Fatalf("worker %d len(extents) = %d, want %d", i, len(res.extents), wantChunks)
		}
		rem := int64(len(res.payload))
		for j, ext := range res.extents {
			wantLen := min(rem, maxObjSize)
			if ext.Offset != 0 || ext.Length != wantLen {
				t.Fatalf("worker %d extent[%d] = %+v, want offset=0 len=%d", i, j, ext, wantLen)
			}
			if _, dup := allKeys[ext.Key]; dup {
				t.Fatalf("worker %d extent[%d] duplicated key %q", i, j, ext.Key)
			}
			allKeys[ext.Key] = struct{}{}
			rem -= wantLen
		}
		got := make([]byte, len(res.payload))
		if n, err := objectstore.ReadExtents(ctx, st, res.extents, got, 0); err != nil || n != len(res.payload) || !bytes.Equal(got, res.payload) {
			t.Fatalf("worker %d ReadExtents() = (%d, %v), match=%v", i, n, err, bytes.Equal(got, res.payload))
		}
	}

	if got := countObjectFiles(t, dir); got != len(allKeys) {
		t.Fatalf("object files = %d, want %d", got, len(allKeys))
	}
	if got := countObjectRows(t, ctx, pool); got != len(allKeys) {
		t.Fatalf("object rows = %d, want %d", got, len(allKeys))
	}
}

func TestPutErrorsAndAtomicRollback(t *testing.T) {
	ctx := context.Background()
	const maxObjSize int64 = objectstore.MinObjectSize

	t.Run("input_and_pre_canceled", func(t *testing.T) {
		dir := t.TempDir()
		pool := pgtest.OpenPool(t)
		st := newTestStore(t, objectstore.Options{
			DB:            pool,
			DataDir:       dir,
			MaxObjectSize: maxObjSize,
		})

		if _, err := st.Put(ctx, nil); !errors.Is(err, objectstore.ErrInvalidInput) {
			t.Fatalf("Put(nil) error = %v, want ErrInvalidInput", err)
		}
		if _, err := st.Put(ctx, zeroProgressReader{}); !errors.Is(err, io.ErrNoProgress) {
			t.Fatalf("Put(zeroProgressReader) error = %v, want io.ErrNoProgress", err)
		}

		preCanceled, cancelPre := context.WithCancel(ctx)
		cancelPre()
		if _, err := st.Put(preCanceled, bytes.NewReader([]byte("hello"))); !errors.Is(err, context.Canceled) {
			t.Fatalf("Put(preCanceled) error = %v, want context.Canceled", err)
		}
		if got := countObjectFiles(t, dir); got != 0 {
			t.Fatalf("files after invalid Puts = %d, want 0", got)
		}
		if got := countObjectRows(t, ctx, pool); got != 0 {
			t.Fatalf("rows after invalid Puts = %d, want 0", got)
		}
	})

	t.Run("mid_stream_reader_error_rolls_back_committed_chunks", func(t *testing.T) {
		dir := t.TempDir()
		pool := pgtest.OpenPool(t)
		st := newTestStore(t, objectstore.Options{
			DB:            pool,
			DataDir:       dir,
			MaxObjectSize: maxObjSize,
		})

		errBoom := errors.New("stream error in chunk 2")
		totalSize := int(maxObjSize)*2 + 16384
		failAt := int(maxObjSize) + 20000
		if _, err := st.Put(ctx, &errAfterNReader{
			data:  makePattern(totalSize, 41),
			limit: failAt,
			err:   errBoom,
		}); !errors.Is(err, errBoom) {
			t.Fatalf("Put(errAfterN) error = %v, want %v", err, errBoom)
		}
		if got := countObjectFiles(t, dir); got != 0 {
			t.Fatalf("leftover files after mid-stream error = %d, want 0", got)
		}
		if got := countObjectRows(t, ctx, pool); got != 0 {
			t.Fatalf("leftover PG rows after mid-stream error = %d, want 0", got)
		}

		okPayload := makePattern(8192, 42)
		exts, err := st.Put(ctx, bytes.NewReader(okPayload))
		if err != nil || len(exts) != 1 {
			t.Fatalf("Put(recovery) = (%+v, %v), want 1 extent", exts, err)
		}
		assertObjectBytes(t, ctx, st, exts[0].Key, okPayload)
	})

	t.Run("mid_stream_ctx_cancel_rolls_back_committed_chunks", func(t *testing.T) {
		dir := t.TempDir()
		pool := pgtest.OpenPool(t)
		st := newTestStore(t, objectstore.Options{
			DB:            pool,
			DataDir:       dir,
			MaxObjectSize: maxObjSize,
		})

		midCtx, cancelMid := context.WithCancel(ctx)
		defer cancelMid()
		reader := &cancelAfterNReader{
			data:   makePattern(int(maxObjSize)*2+16384, 43),
			limit:  int(maxObjSize) + 24576,
			cancel: cancelMid,
		}
		if _, err := st.Put(midCtx, reader); !errors.Is(err, context.Canceled) {
			t.Fatalf("Put(midCanceled) error = %v, want context.Canceled", err)
		}
		if got := countObjectFiles(t, dir); got != 0 {
			t.Fatalf("leftover files after mid-stream cancel = %d, want 0", got)
		}
		if got := countObjectRows(t, ctx, pool); got != 0 {
			t.Fatalf("leftover PG rows after mid-stream cancel = %d, want 0", got)
		}
	})

	t.Run("pg_insert_failure_cleans_local_file", func(t *testing.T) {
		dir := t.TempDir()
		pool := pgtest.OpenPool(t)
		st := newTestStore(t, objectstore.Options{
			DB:            pool,
			DataDir:       dir,
			MaxObjectSize: maxObjSize,
		})

		if _, err := pool.Exec(ctx, `DROP TABLE objectstore.objects`); err != nil {
			t.Fatalf("DROP TABLE error = %v", err)
		}
		if _, err := st.Put(ctx, bytes.NewReader(makePattern(16384, 44))); err == nil {
			t.Fatalf("Put after DROP TABLE succeeded, want error")
		}
		if got := countObjectFiles(t, dir); got != 0 {
			t.Fatalf("leftover files after PG insert failure = %d, want 0", got)
		}
	})
}

func TestStatReadAtAndExtentsIntegration(t *testing.T) {
	dir := t.TempDir()
	st := newTestStore(t, objectstore.Options{
		DataDir:       dir,
		MaxObjectSize: objectstore.MinObjectSize,
	})
	ctx := context.Background()

	if _, err := st.Stat(ctx, "invalid/key"); !errors.Is(err, objectstore.ErrInvalidInput) {
		t.Fatalf("Stat(invalid) error = %v, want ErrInvalidInput", err)
	}
	if _, err := st.Stat(ctx, "missing-object"); !errors.Is(err, objectstore.ErrNotFound) {
		t.Fatalf("Stat(missing) error = %v, want ErrNotFound", err)
	}
	if _, err := st.ReadAt(ctx, "bad/key", make([]byte, 4), 0); !errors.Is(err, objectstore.ErrInvalidInput) {
		t.Fatalf("ReadAt(invalid) error = %v, want ErrInvalidInput", err)
	}
	if _, err := st.ReadAt(ctx, "missing-object", make([]byte, 4), 0); !errors.Is(err, objectstore.ErrNotFound) {
		t.Fatalf("ReadAt(missing) error = %v, want ErrNotFound", err)
	}

	payload := makePattern(int(objectstore.MinObjectSize)*2+1500, 51)
	exts, err := st.Put(ctx, bytes.NewReader(payload))
	if err != nil {
		t.Fatalf("Put() error = %v", err)
	}
	if len(exts) != 3 {
		t.Fatalf("Put() extents = %+v, want 3", exts)
	}
	key := exts[0].Key
	keyLen := exts[0].Length

	if _, err := st.ReadAt(ctx, key, make([]byte, 4), -1); !errors.Is(err, objectstore.ErrOutOfRange) {
		t.Fatalf("ReadAt(off=-1) error = %v, want ErrOutOfRange", err)
	}
	if n, err := st.ReadAt(ctx, key, nil, 0); n != 0 || err != nil {
		t.Fatalf("ReadAt(nil dst) = (%d, %v), want (0, nil)", n, err)
	}
	if n, err := st.ReadAt(ctx, key, []byte{}, keyLen+100); n != 0 || err != nil {
		t.Fatalf("ReadAt(empty dst past EOF) = (%d, %v), want (0, nil)", n, err)
	}
	if n, err := st.ReadAt(ctx, key, make([]byte, 8), keyLen); n != 0 || !errors.Is(err, io.EOF) {
		t.Fatalf("ReadAt(off==size) = (%d, %v), want (0, io.EOF)", n, err)
	}
	overBuf := make([]byte, 500)
	n, err := st.ReadAt(ctx, key, overBuf, keyLen-200)
	if n != 200 || !errors.Is(err, io.EOF) || !bytes.Equal(overBuf[:n], payload[keyLen-200:keyLen]) {
		t.Fatalf("ReadAt(past EOF) = (%d, %v)", n, err)
	}

	reader, err := objectstore.NewExtentReader(ctx, st, exts)
	if err != nil {
		t.Fatalf("NewExtentReader() error = %v", err)
	}
	gotAll := make([]byte, len(payload))
	if n, err := reader.ReadAt(gotAll, 0); err != nil || n != len(payload) || !bytes.Equal(gotAll, payload) {
		t.Fatalf("ExtentReader.ReadAt(full) = (%d, %v), match=%v", n, err, bytes.Equal(gotAll, payload))
	}

	truncated := []objectstore.Extent{{Key: exts[2].Key, Offset: 0, Length: exts[2].Length + 100}}
	if _, err := objectstore.ReadExtents(ctx, st, truncated, make([]byte, int(exts[2].Length)+100), 0); !errors.Is(err, objectstore.ErrIntegrityMismatch) {
		t.Fatalf("ReadExtents(truncated) error = %v, want ErrIntegrityMismatch", err)
	}

	rel, err := objectstore.LocalObjectRelPath(exts[2].Key)
	if err != nil {
		t.Fatalf("LocalObjectRelPath() error = %v", err)
	}
	if err := os.Remove(filepath.Join(dir, rel)); err != nil {
		t.Fatalf("os.Remove() error = %v", err)
	}
	if closer, ok := st.(io.Closer); ok {
		if err := closer.Close(); err != nil {
			t.Fatalf("Close() error = %v", err)
		}
	}
	if _, err := st.ReadAt(ctx, exts[2].Key, make([]byte, 16), 0); !errors.Is(err, objectstore.ErrNotFound) {
		t.Fatalf("ReadAt(missing local file) error = %v, want ErrNotFound", err)
	}
}

func TestDeleteIdempotent(t *testing.T) {
	dir := t.TempDir()
	pool := pgtest.OpenPool(t)
	st := newTestStore(t, objectstore.Options{
		DB:      pool,
		DataDir: dir,
	})
	ctx := context.Background()

	if err := st.Delete(ctx, "invalid/key"); !errors.Is(err, objectstore.ErrInvalidInput) {
		t.Fatalf("Delete(invalid) error = %v, want ErrInvalidInput", err)
	}
	if err := st.Delete(ctx, "never-existed"); err != nil {
		t.Fatalf("Delete(missing) error = %v, want nil", err)
	}

	exts, err := st.Put(ctx, bytes.NewReader(makePattern(2048, 61)))
	if err != nil {
		t.Fatalf("Put() error = %v", err)
	}
	key := exts[0].Key

	if err := st.Delete(ctx, key); err != nil {
		t.Fatalf("Delete(first) error = %v", err)
	}
	if err := st.Delete(ctx, key); err != nil {
		t.Fatalf("Delete(second) error = %v, want nil", err)
	}
	if _, err := st.Stat(ctx, key); !errors.Is(err, objectstore.ErrNotFound) {
		t.Fatalf("Stat(deleted) = %v, want ErrNotFound", err)
	}
	rel, err := objectstore.LocalObjectRelPath(key)
	if err != nil {
		t.Fatalf("LocalObjectRelPath() error = %v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, rel)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("deleted .data still exists: %v", err)
	}
	if got := countObjectRows(t, ctx, pool); got != 0 {
		t.Fatalf("rows after Delete = %d, want 0", got)
	}
}

func TestConcurrentPutReadAtStatDeleteRace(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	pool := pgtest.OpenPool(t)
	st, err := objectstore.New(ctx, objectstore.Options{
		DB:            pool,
		DataDir:       dir,
		MaxObjectSize: objectstore.MinObjectSize,
	})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}

	type writtenItem struct {
		exts []objectstore.Extent
		data []byte
	}
	var (
		itemsMu sync.RWMutex
		items   []writtenItem
		wg      sync.WaitGroup
	)

	const writers = 4
	const putsPerWriter = 10
	for w := range writers {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := range putsPerWriter {
				data := makePattern(8192+(i*3571)%30000, byte(id*31+i))
				exts, err := st.Put(ctx, bytes.NewReader(data))
				if err != nil {
					t.Errorf("writer %d Put(%d) error = %v", id, i, err)
					return
				}
				got := make([]byte, len(data))
				if n, err := objectstore.ReadExtents(ctx, st, exts, got, 0); err != nil {
					if !errors.Is(err, objectstore.ErrNotFound) {
						t.Errorf("writer %d ReadExtents(%d) error = %v", id, i, err)
					}
				} else if n != len(data) || !bytes.Equal(got, data) {
					t.Errorf("writer %d ReadExtents(%d) mismatch", id, i)
				}
				itemsMu.Lock()
				items = append(items, writtenItem{exts: exts, data: data})
				itemsMu.Unlock()
			}
		}(w)
	}

	stopReaders := make(chan struct{})
	var readerWG sync.WaitGroup
	for range 4 {
		readerWG.Add(1)
		go func() {
			defer readerWG.Done()
			for {
				select {
				case <-stopReaders:
					return
				default:
				}
				itemsMu.RLock()
				n := len(items)
				var item writtenItem
				if n > 0 {
					item = items[n-1]
				}
				itemsMu.RUnlock()
				if n == 0 {
					time.Sleep(time.Millisecond)
					continue
				}
				if _, err := st.Stat(ctx, item.exts[0].Key); err != nil && !errors.Is(err, objectstore.ErrNotFound) {
					t.Errorf("concurrent Stat error = %v", err)
				}
				buf := make([]byte, len(item.data))
				gotN, err := objectstore.ReadExtents(ctx, st, item.exts, buf, 0)
				if err == nil && (gotN != len(item.data) || !bytes.Equal(buf, item.data)) {
					t.Errorf("concurrent ReadExtents corrupted data")
				} else if err != nil && !errors.Is(err, objectstore.ErrNotFound) {
					t.Errorf("concurrent ReadExtents unexpected error = %v", err)
				}
			}
		}()
	}

	wg.Wait()
	close(stopReaders)
	readerWG.Wait()

	keySet := make(map[objectstore.ObjectKey]struct{})
	for _, item := range items {
		for _, ext := range item.exts {
			keySet[ext.Key] = struct{}{}
		}
	}

	var delWG sync.WaitGroup
	for key := range keySet {
		k := key
		delWG.Add(2)
		go func() {
			defer delWG.Done()
			if err := st.Delete(ctx, k); err != nil {
				t.Errorf("concurrent Delete(%s) error = %v", k, err)
			}
		}()
		go func() {
			defer delWG.Done()
			buf := make([]byte, 64)
			_, err := st.ReadAt(ctx, k, buf, 0)
			if err != nil && !errors.Is(err, objectstore.ErrNotFound) && !errors.Is(err, io.EOF) {
				t.Errorf("concurrent ReadAt during Delete(%s) error = %v", k, err)
			}
		}()
	}
	delWG.Wait()

	reopened, err := objectstore.New(ctx, objectstore.Options{
		DB:          pool,
		DataDir:     dir,
		SkipMigrate: true,
	})
	if err != nil {
		t.Fatalf("reopen New() error = %v", err)
	}

	for key := range keySet {
		if _, err := reopened.Stat(ctx, key); !errors.Is(err, objectstore.ErrNotFound) {
			t.Fatalf("Stat(%s) after reopen = %v, want ErrNotFound", key, err)
		}
	}
	if got := countObjectFiles(t, dir); got != 0 {
		t.Fatalf("leftover files after deleting all keys = %d, want 0", got)
	}
	if got := countObjectRows(t, ctx, pool); got != 0 {
		t.Fatalf("leftover PG rows after deleting all keys = %d, want 0", got)
	}
}

func TestReadCacheHitEvictionDeleteAndClose(t *testing.T) {
	ctx := context.Background()

	t.Run("hit_bypasses_pg_and_open", func(t *testing.T) {
		pool := pgtest.OpenPool(t)
		dir := t.TempDir()
		st := newTestStore(t, objectstore.Options{
			DB:            pool,
			DataDir:       dir,
			ReadCacheSize: 8,
		})
		closer, ok := st.(io.Closer)
		if !ok {
			t.Fatalf("Store implementation does not satisfy io.Closer")
		}
		defer func() { _ = closer.Close() }()

		payload := makePattern(8192, 71)
		exts, err := st.Put(ctx, bytes.NewReader(payload))
		if err != nil || len(exts) != 1 {
			t.Fatalf("Put() = (%+v, %v)", exts, err)
		}
		key := exts[0].Key
		assertObjectBytes(t, ctx, st, key, payload)

		if _, err := pool.Exec(ctx, `DELETE FROM objectstore.objects WHERE key = $1`, string(key)); err != nil {
			t.Fatalf("direct DELETE from PG failed: %v", err)
		}
		rel, err := objectstore.LocalObjectRelPath(key)
		if err != nil {
			t.Fatalf("LocalObjectRelPath() error = %v", err)
		}
		if err := os.Remove(filepath.Join(dir, rel)); err != nil {
			t.Fatalf("os.Remove() error = %v", err)
		}

		var wg sync.WaitGroup
		for g := range 16 {
			wg.Add(1)
			go func(id int) {
				defer wg.Done()
				off := int64((id * 257) % (len(payload) - 512))
				buf := make([]byte, 512)
				n, err := st.ReadAt(ctx, key, buf, off)
				if err != nil || n != len(buf) || !bytes.Equal(buf, payload[off:off+int64(len(buf))]) {
					t.Errorf("goroutine %d cached ReadAt = (%d, %v)", id, n, err)
				}
			}(g)
		}
		wg.Wait()

		if n, err := st.ReadAt(ctx, key, make([]byte, 4), int64(len(payload))); n != 0 || !errors.Is(err, io.EOF) {
			t.Fatalf("cached ReadAt(at EOF) = (%d, %v), want (0, io.EOF)", n, err)
		}
		if n, err := st.ReadAt(ctx, key, nil, 0); n != 0 || err != nil {
			t.Fatalf("cached ReadAt(empty dst) = (%d, %v), want (0, nil)", n, err)
		}
	})

	t.Run("lru_eviction", func(t *testing.T) {
		dir := t.TempDir()
		st := newTestStore(t, objectstore.Options{
			DataDir:       dir,
			ReadCacheSize: 2,
		})
		closer := st.(io.Closer)
		defer func() { _ = closer.Close() }()

		p1 := makePattern(4096, 81)
		p2 := makePattern(4096, 82)
		p3 := makePattern(4096, 83)
		e1, err := st.Put(ctx, bytes.NewReader(p1))
		if err != nil {
			t.Fatalf("Put(p1) error = %v", err)
		}
		e2, err := st.Put(ctx, bytes.NewReader(p2))
		if err != nil {
			t.Fatalf("Put(p2) error = %v", err)
		}
		e3, err := st.Put(ctx, bytes.NewReader(p3))
		if err != nil {
			t.Fatalf("Put(p3) error = %v", err)
		}
		k1, k2, k3 := e1[0].Key, e2[0].Key, e3[0].Key

		assertObjectBytes(t, ctx, st, k1, p1)
		assertObjectBytes(t, ctx, st, k2, p2)
		assertObjectBytes(t, ctx, st, k1, p1)
		assertObjectBytes(t, ctx, st, k3, p3)

		for _, k := range []objectstore.ObjectKey{k1, k2, k3} {
			rel, err := objectstore.LocalObjectRelPath(k)
			if err != nil {
				t.Fatalf("LocalObjectRelPath(%s) error = %v", k, err)
			}
			if err := os.Remove(filepath.Join(dir, rel)); err != nil {
				t.Fatalf("os.Remove(%s) error = %v", k, err)
			}
		}

		assertObjectBytes(t, ctx, st, k1, p1)
		assertObjectBytes(t, ctx, st, k3, p3)
		if _, err := st.ReadAt(ctx, k2, make([]byte, 16), 0); !errors.Is(err, objectstore.ErrNotFound) {
			t.Fatalf("ReadAt(evicted k2) error = %v, want ErrNotFound", err)
		}
	})

	t.Run("delete_evicts_cached_fd", func(t *testing.T) {
		st := newTestStore(t, objectstore.Options{
			ReadCacheSize: 8,
		})
		closer := st.(io.Closer)
		defer func() { _ = closer.Close() }()

		p := makePattern(2048, 91)
		exts, err := st.Put(ctx, bytes.NewReader(p))
		if err != nil {
			t.Fatalf("Put() error = %v", err)
		}
		key := exts[0].Key
		assertObjectBytes(t, ctx, st, key, p)

		if err := st.Delete(ctx, key); err != nil {
			t.Fatalf("Delete() error = %v", err)
		}
		if _, err := st.ReadAt(ctx, key, make([]byte, 16), 0); !errors.Is(err, objectstore.ErrNotFound) {
			t.Fatalf("ReadAt(deleted cached key) error = %v, want ErrNotFound", err)
		}
	})

	t.Run("close_evicts_and_closes_fds", func(t *testing.T) {
		dir := t.TempDir()
		st := newTestStore(t, objectstore.Options{
			DataDir:       dir,
			ReadCacheSize: 8,
		})
		closer := st.(io.Closer)

		p1 := makePattern(1024, 95)
		p2 := makePattern(1024, 96)
		e1, err := st.Put(ctx, bytes.NewReader(p1))
		if err != nil {
			t.Fatalf("Put(p1) error = %v", err)
		}
		e2, err := st.Put(ctx, bytes.NewReader(p2))
		if err != nil {
			t.Fatalf("Put(p2) error = %v", err)
		}
		k1, k2 := e1[0].Key, e2[0].Key
		assertObjectBytes(t, ctx, st, k1, p1)
		assertObjectBytes(t, ctx, st, k2, p2)

		for _, k := range []objectstore.ObjectKey{k1, k2} {
			rel, err := objectstore.LocalObjectRelPath(k)
			if err != nil {
				t.Fatalf("LocalObjectRelPath(%s) error = %v", k, err)
			}
			if err := os.Remove(filepath.Join(dir, rel)); err != nil {
				t.Fatalf("os.Remove(%s) error = %v", k, err)
			}
		}

		assertObjectBytes(t, ctx, st, k1, p1)
		assertObjectBytes(t, ctx, st, k2, p2)

		if err := closer.Close(); err != nil {
			t.Fatalf("Close(first) error = %v", err)
		}
		if err := closer.Close(); err != nil {
			t.Fatalf("Close(second) error = %v", err)
		}
		if _, err := st.ReadAt(ctx, k1, make([]byte, 16), 0); !errors.Is(err, objectstore.ErrNotFound) {
			t.Fatalf("ReadAt(k1 after Close) error = %v, want ErrNotFound", err)
		}
		if _, err := st.ReadAt(ctx, k2, make([]byte, 16), 0); !errors.Is(err, objectstore.ErrNotFound) {
			t.Fatalf("ReadAt(k2 after Close) error = %v, want ErrNotFound", err)
		}
	})

	t.Run("concurrent_read_evict_delete_close_race", func(t *testing.T) {
		st := newTestStore(t, objectstore.Options{
			ReadCacheSize: 4,
		})
		closer := st.(io.Closer)
		defer func() { _ = closer.Close() }()

		const numObjs = 16
		keys := make([]objectstore.ObjectKey, numObjs)
		payloads := make([][]byte, numObjs)
		for i := range numObjs {
			payloads[i] = makePattern(4096+i*128, byte(100+i))
			exts, err := st.Put(ctx, bytes.NewReader(payloads[i]))
			if err != nil {
				t.Fatalf("Put(%d) error = %v", i, err)
			}
			keys[i] = exts[0].Key
		}

		var wg sync.WaitGroup
		for r := range 8 {
			wg.Add(1)
			go func(id int) {
				defer wg.Done()
				buf := make([]byte, 512)
				for iter := range 64 {
					idx := (id*7 + iter) % numObjs
					n, err := st.ReadAt(ctx, keys[idx], buf, 256)
					if err != nil {
						if !errors.Is(err, objectstore.ErrNotFound) {
							t.Errorf("reader %d ReadAt(%d) unexpected error = %v", id, idx, err)
						}
						continue
					}
					if n != len(buf) || !bytes.Equal(buf, payloads[idx][256:768]) {
						t.Errorf("reader %d ReadAt(%d) corrupted data", id, idx)
					}
				}
			}(r)
		}

		wg.Add(2)
		go func() {
			defer wg.Done()
			for i := 0; i < numObjs; i += 2 {
				if err := st.Delete(ctx, keys[i]); err != nil {
					t.Errorf("Delete(%d) error = %v", i, err)
				}
			}
		}()
		go func() {
			defer wg.Done()
			for range 8 {
				if err := closer.Close(); err != nil {
					t.Errorf("Close() error = %v", err)
				}
				time.Sleep(time.Millisecond)
			}
		}()

		wg.Wait()

		for i := 0; i < numObjs; i += 2 {
			if _, err := st.ReadAt(ctx, keys[i], make([]byte, 16), 0); !errors.Is(err, objectstore.ErrNotFound) {
				t.Fatalf("ReadAt(deleted %d) error = %v, want ErrNotFound", i, err)
			}
		}
		for i := 1; i < numObjs; i += 2 {
			assertObjectBytes(t, ctx, st, keys[i], payloads[i])
		}
	})
}
