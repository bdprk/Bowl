package objectstore

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
)

func packingPattern(size int, seed byte) []byte {
	data := make([]byte, size)
	for i := range data {
		data[i] = byte((i*29 + int(seed)*19 + i/251 + 7) & 0xff)
	}
	return data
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
	rem := r.limit - r.offset
	if rem > len(p) {
		rem = len(p)
	}
	n := copy(p[:rem], r.data[r.offset:r.offset+rem])
	r.offset += n
	return n, nil
}

type zeroProgressReader struct{}

func (zeroProgressReader) Read(p []byte) (int, error) {
	return 0, nil
}

func TestPackingSequentialSmallPutsAndZeroBytePut(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	st, err := Open(Options{
		DataDir:       dir,
		ChunkSize:     MinChunkSize,
		MaxObjectSize: 256 << 10,
		SyncOnWrite:   BoolPtr(false),
	})
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	defer func() {
		_ = st.Close()
	}()

	ls := st.(*localStore)

	if exts, err := st.Put(ctx, bytes.NewReader(nil)); err != nil || len(exts) != 0 {
		t.Fatalf("Put(empty) = (%+v, %v), want (nil, nil)", exts, err)
	}
	if exts, err := st.Put(ctx, bytes.NewReader(nil), WithNewObject()); err != nil || len(exts) != 0 {
		t.Fatalf("Put(empty, WithNewObject) on fresh store = (%+v, %v), want (nil, nil)", exts, err)
	}
	if got := countObjectFiles(t, dir); got != 0 {
		t.Fatalf("object file count after zero-byte Puts = %d, want 0", got)
	}
	if got := ls.keyLocks.len(); got != 0 {
		t.Fatalf("keyLocks after zero-byte Puts = %d, want 0", got)
	}

	sizes := []int{100, 333, 4096, 17, 2500}
	var (
		sharedKey ObjectKey
		wantOff   int64
		combined  []byte
	)

	for i, sz := range sizes {
		if i == 2 {
			if exts, err := st.Put(ctx, bytes.NewReader(nil)); err != nil || len(exts) != 0 {
				t.Fatalf("mid-stream Put(empty) = (%+v, %v), want (nil, nil)", exts, err)
			}
		}

		payload := packingPattern(sz, byte(i+1))
		var putCtx context.Context = ctx
		if i == 0 {
			putCtx = nil
		}
		exts, err := st.Put(putCtx, bytes.NewReader(payload))
		if err != nil {
			t.Fatalf("Put(%d) error = %v", i, err)
		}
		if len(exts) != 1 {
			t.Fatalf("Put(%d) returned %d extents, want 1", i, len(exts))
		}
		if i == 0 {
			sharedKey = exts[0].Key
			parsed, err := uuid.Parse(string(sharedKey))
			if err != nil || parsed.Version() != 7 {
				t.Fatalf("Put(0) key = %q (err=%v, ver=%v), want UUIDv7", sharedKey, err, parsed.Version())
			}
		} else if exts[0].Key != sharedKey {
			t.Fatalf("Put(%d) key = %q, want shared key %q", i, exts[0].Key, sharedKey)
		}
		if exts[0].Offset != wantOff || exts[0].Length != int64(sz) {
			t.Fatalf("Put(%d) extent = %+v, want offset=%d length=%d", i, exts[0], wantOff, sz)
		}

		wantOff += int64(sz)
		combined = append(combined, payload...)

		meta, err := st.Stat(ctx, sharedKey)
		if err != nil {
			t.Fatalf("Stat(%d) error = %v", i, err)
		}
		if meta.Key != sharedKey || meta.Size != wantOff || meta.CacheState != CacheFull || meta.LocalCachedBytes != wantOff {
			t.Fatalf("Stat(%d) = %+v, want size=%d FULL", i, meta, wantOff)
		}

		gotPart := make([]byte, sz)
		if n, err := ReadExtents(ctx, st, exts, gotPart, 0); err != nil || n != sz || !bytes.Equal(gotPart, payload) {
			t.Fatalf("ReadExtents(%d) = (%d, %v), match=%v", i, n, err, bytes.Equal(gotPart, payload))
		}
	}

	if got := countObjectFiles(t, dir); got != 1 {
		t.Fatalf("object file count after packed Puts = %d, want 1", got)
	}

	gotAll := make([]byte, len(combined))
	if n, err := st.ReadAt(ctx, sharedKey, gotAll, 0); err != nil || n != len(combined) || !bytes.Equal(gotAll, combined) {
		t.Fatalf("ReadAt(combined) = (%d, %v), match=%v", n, err, bytes.Equal(gotAll, combined))
	}
}

func TestPackingAutoRolloverAndOversizedStream(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	const maxObjSize int64 = 128 << 10

	st, err := Open(Options{
		DataDir:         dir,
		ChunkSize:       MinChunkSize,
		MaxObjectSize:   maxObjSize,
		WriteBufferSize: MinWriteBufferSize,
		SyncOnWrite:     BoolPtr(true),
	})
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	defer func() {
		_ = st.Close()
	}()

	ls := st.(*localStore)

	bigSize := 350 << 10
	bigPayload := packingPattern(bigSize, 11)
	exts, err := st.Put(ctx, bytes.NewReader(bigPayload))
	if err != nil {
		t.Fatalf("Put(350KiB) error = %v", err)
	}
	if len(exts) != 3 {
		t.Fatalf("Put(350KiB) returned %d extents (%+v), want 3", len(exts), exts)
	}

	wantLens := []int64{maxObjSize, maxObjSize, int64(bigSize) - 2*maxObjSize}
	seenKeys := make(map[ObjectKey]bool)
	for i, ext := range exts {
		if ext.Offset != 0 || ext.Length != wantLens[i] {
			t.Fatalf("extent[%d] = %+v, want offset=0 length=%d", i, ext, wantLens[i])
		}
		if seenKeys[ext.Key] {
			t.Fatalf("duplicate key %q in multi-object extents", ext.Key)
		}
		seenKeys[ext.Key] = true
		parsed, err := uuid.Parse(string(ext.Key))
		if err != nil || parsed.Version() != 7 {
			t.Fatalf("extent[%d] key = %q (err=%v, ver=%v), want UUIDv7", i, ext.Key, err, parsed.Version())
		}
	}

	for i := range 2 {
		meta, err := st.Stat(ctx, exts[i].Key)
		if err != nil {
			t.Fatalf("Stat(rolled %d) error = %v", i, err)
		}
		expectedSlice := bigPayload[int64(i)*maxObjSize : int64(i+1)*maxObjSize]
		wantSHA := testSHA256Hex(expectedSlice)
		if meta.Size != maxObjSize || meta.SHA256 != wantSHA || meta.CacheState != CacheFull || meta.LocalCachedBytes != maxObjSize {
			t.Fatalf("Stat(rolled %d) = %+v, want size=%d sha=%s FULL", i, meta, maxObjSize, wantSHA)
		}

		relPath, err := LocalObjectRelPath(exts[i].Key)
		if err != nil {
			t.Fatalf("LocalObjectRelPath(%d) error = %v", i, err)
		}
		onDisk, err := os.ReadFile(filepath.Join(dir, relPath))
		if err != nil {
			t.Fatalf("ReadFile(%d) error = %v", i, err)
		}
		if !bytes.Equal(onDisk, expectedSlice) {
			t.Fatalf("on-disk bytes mismatch for rolled object %d", i)
		}
	}

	gotBig := make([]byte, len(bigPayload))
	if n, err := ReadExtents(ctx, st, exts, gotBig, 0); err != nil || n != len(bigPayload) || !bytes.Equal(gotBig, bigPayload) {
		t.Fatalf("ReadExtents(350KiB) = (%d, %v), match=%v", n, err, bytes.Equal(gotBig, bigPayload))
	}

	tailKey := exts[2].Key
	tailStart := exts[2].Length
	tailData := append([]byte(nil), bigPayload[2*maxObjSize:]...)

	follow1 := packingPattern(20<<10, 12)
	f1Exts, err := st.Put(ctx, bytes.NewReader(follow1))
	if err != nil {
		t.Fatalf("Put(follow1) error = %v", err)
	}
	if len(f1Exts) != 1 || f1Exts[0].Key != tailKey || f1Exts[0].Offset != tailStart || f1Exts[0].Length != int64(len(follow1)) {
		t.Fatalf("Put(follow1) = %+v, want appended to %q at %d", f1Exts, tailKey, tailStart)
	}
	tailData = append(tailData, follow1...)

	remLen := int(maxObjSize) - len(tailData)
	follow2 := packingPattern(remLen, 13)
	f2Exts, err := st.Put(ctx, bytes.NewReader(follow2))
	if err != nil {
		t.Fatalf("Put(exact fill) error = %v", err)
	}
	if len(f2Exts) != 1 || f2Exts[0].Key != tailKey || f2Exts[0].Offset != int64(len(tailData)) || f2Exts[0].Length != int64(remLen) {
		t.Fatalf("Put(exact fill) = %+v, want exact tail fill on %q", f2Exts, tailKey)
	}
	tailData = append(tailData, follow2...)

	if got := ls.keyLocks.len(); got != 0 {
		t.Fatalf("keyLocks after exact rollover = %d, want 0", got)
	}
	meta3, err := st.Stat(ctx, tailKey)
	if err != nil {
		t.Fatalf("Stat(obj 3) error = %v", err)
	}
	if meta3.Size != maxObjSize || meta3.SHA256 != testSHA256Hex(tailData) {
		t.Fatalf("Stat(obj 3) = %+v, want size=%d sha=%s", meta3, maxObjSize, testSHA256Hex(tailData))
	}

	afterRoll := packingPattern(10<<10, 14)
	afterExts, err := st.Put(ctx, bytes.NewReader(afterRoll))
	if err != nil {
		t.Fatalf("Put(after exact fill) error = %v", err)
	}
	if len(afterExts) != 1 || seenKeys[afterExts[0].Key] || afterExts[0].Offset != 0 || afterExts[0].Length != int64(len(afterRoll)) {
		t.Fatalf("Put(after exact fill) = %+v, want 4th fresh object at offset 0", afterExts)
	}

	stMerge, err := Open(Options{
		DataDir:         t.TempDir(),
		ChunkSize:       MinChunkSize,
		MaxObjectSize:   256 << 10,
		WriteBufferSize: MinWriteBufferSize,
		SyncOnWrite:     BoolPtr(false),
	})
	if err != nil {
		t.Fatalf("Open(merge) error = %v", err)
	}
	defer func() {
		_ = stMerge.Close()
	}()

	multiBufPayload := packingPattern(150<<10, 15)
	mergedExts, err := stMerge.Put(ctx, bytes.NewReader(multiBufPayload))
	if err != nil {
		t.Fatalf("Put(150KiB) error = %v", err)
	}
	if len(mergedExts) != 1 || mergedExts[0].Offset != 0 || mergedExts[0].Length != int64(len(multiBufPayload)) {
		t.Fatalf("Put(150KiB across multiple write buffers) = %+v, want single merged extent", mergedExts)
	}
	gotMerged := make([]byte, len(multiBufPayload))
	if n, err := ReadExtents(ctx, stMerge, mergedExts, gotMerged, 0); err != nil || n != len(multiBufPayload) || !bytes.Equal(gotMerged, multiBufPayload) {
		t.Fatalf("ReadExtents(merged) = (%d, %v), match=%v", n, err, bytes.Equal(gotMerged, multiBufPayload))
	}
}

func TestPackingWithNewObjectAndZeroByteSwitch(t *testing.T) {
	ctx := context.Background()
	st, err := Open(Options{
		DataDir:         t.TempDir(),
		ChunkSize:       MinChunkSize,
		MaxObjectSize:   128 << 10,
		WriteBufferSize: MinWriteBufferSize,
		SyncOnWrite:     BoolPtr(true),
	})
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	defer func() {
		_ = st.Close()
	}()

	ls := st.(*localStore)

	p1 := packingPattern(5000, 21)
	ext1, err := st.Put(ctx, bytes.NewReader(p1))
	if err != nil {
		t.Fatalf("Put(p1) error = %v", err)
	}
	key1 := ext1[0].Key

	meta1Active, err := st.Stat(ctx, key1)
	if err != nil {
		t.Fatalf("Stat(key1 active) error = %v", err)
	}
	if meta1Active.Size != int64(len(p1)) || meta1Active.SHA256 != "" {
		t.Fatalf("Stat(key1 active) = %+v, want size=%d empty sha", meta1Active, len(p1))
	}

	p2 := packingPattern(7000, 22)
	ext2, err := st.Put(ctx, bytes.NewReader(p2), WithNewObject())
	if err != nil {
		t.Fatalf("Put(p2, WithNewObject) error = %v", err)
	}
	if len(ext2) != 1 || ext2[0].Key == key1 || ext2[0].Offset != 0 || ext2[0].Length != int64(len(p2)) {
		t.Fatalf("Put(p2, WithNewObject) = %+v, want new key != %q at offset 0", ext2, key1)
	}
	key2 := ext2[0].Key

	meta1Final, err := st.Stat(ctx, key1)
	if err != nil {
		t.Fatalf("Stat(key1 finalized) error = %v", err)
	}
	if meta1Final.Size != int64(len(p1)) || meta1Final.SHA256 != testSHA256Hex(p1) {
		t.Fatalf("Stat(key1 finalized) = %+v, want size=%d sha=%s", meta1Final, len(p1), testSHA256Hex(p1))
	}
	rec1, err := ls.meta.Get(ctx, key1)
	if err != nil || rec1.Active {
		t.Fatalf("meta.Get(key1) = (%+v, %v), want Active=false", rec1, err)
	}

	p3 := packingPattern(3000, 23)
	ext3, err := st.Put(ctx, bytes.NewReader(p3))
	if err != nil {
		t.Fatalf("Put(p3) error = %v", err)
	}
	if len(ext3) != 1 || ext3[0].Key != key2 || ext3[0].Offset != int64(len(p2)) {
		t.Fatalf("Put(p3) = %+v, want appended to %q", ext3, key2)
	}

	emptyExts, err := st.Put(ctx, bytes.NewReader(nil), WithNewObject())
	if err != nil || len(emptyExts) != 0 {
		t.Fatalf("Put(0, WithNewObject) = (%+v, %v), want (nil, nil)", emptyExts, err)
	}
	if got := ls.keyLocks.len(); got != 0 {
		t.Fatalf("keyLocks after 0-byte WithNewObject = %d, want 0", got)
	}

	p23 := append(append([]byte(nil), p2...), p3...)
	meta2Final, err := st.Stat(ctx, key2)
	if err != nil {
		t.Fatalf("Stat(key2 finalized) error = %v", err)
	}
	if meta2Final.Size != int64(len(p23)) || meta2Final.SHA256 != testSHA256Hex(p23) {
		t.Fatalf("Stat(key2 finalized) = %+v, want size=%d sha=%s", meta2Final, len(p23), testSHA256Hex(p23))
	}

	p4 := packingPattern(1000, 24)
	ext4, err := st.Put(ctx, bytes.NewReader(p4))
	if err != nil {
		t.Fatalf("Put(p4) error = %v", err)
	}
	if len(ext4) != 1 || ext4[0].Key == key2 || ext4[0].Offset != 0 {
		t.Fatalf("Put(p4) = %+v, want new object != %q at offset 0", ext4, key2)
	}
	key3 := ext4[0].Key

	p5 := packingPattern(150<<10, 25)
	ext5, err := st.Put(ctx, bytes.NewReader(p5), WithNewObject())
	if err != nil {
		t.Fatalf("Put(150KiB, WithNewObject) error = %v", err)
	}
	if len(ext5) != 2 || ext5[0].Key == key3 || ext5[0].Length != 128<<10 || ext5[1].Length != 22<<10 {
		t.Fatalf("Put(150KiB, WithNewObject) = %+v, want 2 extents [128KiB, 22KiB] off new keys", ext5)
	}
	meta3Final, err := st.Stat(ctx, key3)
	if err != nil {
		t.Fatalf("Stat(key3 finalized) error = %v", err)
	}
	if meta3Final.Size != int64(len(p4)) || meta3Final.SHA256 != testSHA256Hex(p4) {
		t.Fatalf("Stat(key3 finalized) = %+v, want size=%d sha=%s", meta3Final, len(p4), testSHA256Hex(p4))
	}
	got5 := make([]byte, len(p5))
	if n, err := ReadExtents(ctx, st, ext5, got5, 0); err != nil || n != len(p5) || !bytes.Equal(got5, p5) {
		t.Fatalf("ReadExtents(p5) = (%d, %v), match=%v", n, err, bytes.Equal(got5, p5))
	}
}

func TestPackingReaderErrorsAndNoProgress(t *testing.T) {
	ctx := context.Background()
	st, err := Open(Options{
		DataDir:         t.TempDir(),
		ChunkSize:       MinChunkSize,
		MaxObjectSize:   256 << 10,
		WriteBufferSize: MinWriteBufferSize,
		SyncOnWrite:     BoolPtr(false),
	})
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	defer func() {
		_ = st.Close()
	}()

	if _, err := st.Put(ctx, zeroProgressReader{}); !errors.Is(err, io.ErrNoProgress) {
		t.Fatalf("Put(zeroProgressReader) error = %v, want io.ErrNoProgress", err)
	}

	p0 := packingPattern(10<<10, 31)
	ext0, err := st.Put(ctx, bytes.NewReader(p0))
	if err != nil {
		t.Fatalf("Put(p0) error = %v", err)
	}
	key := ext0[0].Key

	errBoom := errors.New("injected stream failure")
	earlyFail := &errAfterNReader{
		data:  packingPattern(4096, 32),
		limit: 1000,
		err:   errBoom,
	}
	if _, err := st.Put(ctx, earlyFail); !errors.Is(err, errBoom) {
		t.Fatalf("Put(earlyFail) error = %v, want %v", err, errBoom)
	}

	metaAfterEarly, err := st.Stat(ctx, key)
	if err != nil {
		t.Fatalf("Stat(after earlyFail) error = %v", err)
	}
	if metaAfterEarly.Size != int64(len(p0)) {
		t.Fatalf("Stat(after earlyFail).Size = %d, want %d", metaAfterEarly.Size, len(p0))
	}

	midFail := &errAfterNReader{
		data:  packingPattern(100<<10, 33),
		limit: (70 << 10),
		err:   errBoom,
	}
	if _, err := st.Put(ctx, midFail); !errors.Is(err, errBoom) {
		t.Fatalf("Put(midFail) error = %v, want %v", err, errBoom)
	}

	got0 := make([]byte, len(p0))
	if n, err := ReadExtents(ctx, st, ext0, got0, 0); err != nil || n != len(p0) || !bytes.Equal(got0, p0) {
		t.Fatalf("ReadExtents(p0 after stream errors) = (%d, %v), match=%v", n, err, bytes.Equal(got0, p0))
	}

	pNext := packingPattern(8192, 34)
	extNext, err := st.Put(ctx, bytes.NewReader(pNext))
	if err != nil {
		t.Fatalf("Put(pNext after errors) error = %v", err)
	}
	gotNext := make([]byte, len(pNext))
	if n, err := ReadExtents(ctx, st, extNext, gotNext, 0); err != nil || n != len(pNext) || !bytes.Equal(gotNext, pNext) {
		t.Fatalf("ReadExtents(pNext) = (%d, %v), match=%v", n, err, bytes.Equal(gotNext, pNext))
	}

	if exts, err := st.Put(ctx, bytes.NewReader(nil), WithNewObject()); err != nil || len(exts) != 0 {
		t.Fatalf("finalize after stream errors = (%+v, %v), want (nil, nil)", exts, err)
	}
	finalMeta, err := st.Stat(ctx, key)
	if err != nil {
		t.Fatalf("Stat(key finalized) error = %v", err)
	}
	fullBytes := make([]byte, finalMeta.Size)
	if n, err := st.ReadAt(ctx, key, fullBytes, 0); err != nil || int64(n) != finalMeta.Size {
		t.Fatalf("ReadAt(full key) = (%d, %v), want %d", n, err, finalMeta.Size)
	}
	if finalMeta.SHA256 != testSHA256Hex(fullBytes) {
		t.Fatalf("finalized SHA256 after mid-stream error = %s, want %s", finalMeta.SHA256, testSHA256Hex(fullBytes))
	}
}

func TestPackingExtentsSizeReadExtentsAndExtentReader(t *testing.T) {
	ctx := context.Background()

	t.Run("extents_size_validation", func(t *testing.T) {
		if sz, err := ExtentsSize(nil); err != nil || sz != 0 {
			t.Fatalf("ExtentsSize(nil) = (%d, %v), want (0, nil)", sz, err)
		}
		if sz, err := ExtentsSize([]Extent{}); err != nil || sz != 0 {
			t.Fatalf("ExtentsSize(empty) = (%d, %v), want (0, nil)", sz, err)
		}
		valid := []Extent{
			{Key: "obj-a", Offset: 0, Length: 0},
			{Key: "obj-a", Offset: 10, Length: 50},
			{Key: "obj-b", Offset: 0, Length: 25},
		}
		if sz, err := ExtentsSize(valid); err != nil || sz != 75 {
			t.Fatalf("ExtentsSize(valid) = (%d, %v), want (75, nil)", sz, err)
		}

		badCases := []struct {
			name string
			exts []Extent
		}{
			{name: "empty_key", exts: []Extent{{Key: "", Offset: 0, Length: 1}}},
			{name: "invalid_key", exts: []Extent{{Key: "bad/key", Offset: 0, Length: 1}}},
			{name: "negative_offset", exts: []Extent{{Key: "obj-a", Offset: -1, Length: 1}}},
			{name: "negative_length", exts: []Extent{{Key: "obj-a", Offset: 0, Length: -1}}},
			{name: "extent_range_overflow", exts: []Extent{{Key: "obj-a", Offset: math.MaxInt64 - 5, Length: 10}}},
			{name: "total_overflow", exts: []Extent{
				{Key: "obj-a", Offset: 0, Length: math.MaxInt64/2 + 10},
				{Key: "obj-b", Offset: 0, Length: math.MaxInt64/2 + 10},
			}},
		}
		for _, tc := range badCases {
			if _, err := ExtentsSize(tc.exts); !errors.Is(err, ErrInvalidInput) {
				t.Fatalf("ExtentsSize(%s) error = %v, want ErrInvalidInput", tc.name, err)
			}
		}
	})

	st, err := Open(Options{
		DataDir:         t.TempDir(),
		ChunkSize:       MinChunkSize,
		MaxObjectSize:   MinObjectSize,
		WriteBufferSize: MinWriteBufferSize,
		SyncOnWrite:     BoolPtr(false),
	})
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	defer func() {
		_ = st.Close()
	}()

	prefix := packingPattern(1111, 40)
	if _, err := st.Put(ctx, bytes.NewReader(prefix)); err != nil {
		t.Fatalf("Put(prefix) error = %v", err)
	}

	payload := packingPattern(160<<10, 41)
	rawExts, err := st.Put(ctx, bytes.NewReader(payload))
	if err != nil {
		t.Fatalf("Put(payload) error = %v", err)
	}
	if len(rawExts) != 3 {
		t.Fatalf("expected 3 extents across 64KiB objects, got %d (%+v)", len(rawExts), rawExts)
	}

	withZero := []Extent{
		{Key: rawExts[0].Key, Offset: 0, Length: 0},
		rawExts[0],
		{Key: rawExts[1].Key, Offset: 0, Length: 0},
		rawExts[1],
		rawExts[2],
		{Key: rawExts[2].Key, Offset: rawExts[2].Length, Length: 0},
	}

	sz, err := ExtentsSize(withZero)
	if err != nil || sz != int64(len(payload)) {
		t.Fatalf("ExtentsSize(withZero) = (%d, %v), want (%d, nil)", sz, err, len(payload))
	}

	extsCopy := append([]Extent(nil), withZero...)
	reader, err := NewExtentReader(ctx, st, extsCopy)
	if err != nil {
		t.Fatalf("NewExtentReader() error = %v", err)
	}
	extsCopy[1].Length = 1
	if reader.Size() != int64(len(payload)) {
		t.Fatalf("ExtentReader.Size() = %d, want %d", reader.Size(), len(payload))
	}

	boundary1 := rawExts[0].Length
	boundary2 := boundary1 + rawExts[1].Length
	total := int64(len(payload))

	type readCase struct {
		name    string
		off     int64
		size    int
		wantN   int
		wantErr error
	}
	cases := []readCase{
		{name: "full_read", off: 0, size: len(payload), wantN: len(payload)},
		{name: "start_unaligned", off: 13, size: 777, wantN: 777},
		{name: "cross_boundary_1", off: boundary1 - 123, size: 456, wantN: 456},
		{name: "exact_boundary_1", off: boundary1, size: 1024, wantN: 1024},
		{name: "cross_all_three", off: boundary1 - 512, size: int(rawExts[1].Length) + 1024, wantN: int(rawExts[1].Length) + 1024},
		{name: "cross_boundary_2", off: boundary2 - 17, size: 99, wantN: 99},
		{name: "exact_tail", off: total - 250, size: 250, wantN: 250},
		{name: "past_eof", off: total - 123, size: 500, wantN: 123, wantErr: io.EOF},
		{name: "at_eof", off: total, size: 16, wantN: 0, wantErr: io.EOF},
		{name: "beyond_eof", off: total + 100, size: 16, wantN: 0, wantErr: io.EOF},
		{name: "empty_dst_at_0", off: 0, size: 0, wantN: 0},
		{name: "empty_dst_beyond_eof", off: total + 50, size: 0, wantN: 0},
	}

	for _, tc := range cases {
		t.Run("ReadExtents/"+tc.name, func(t *testing.T) {
			var buf []byte
			if tc.size > 0 {
				buf = make([]byte, tc.size)
			}
			n, err := ReadExtents(ctx, st, withZero, buf, tc.off)
			if n != tc.wantN || !errors.Is(err, tc.wantErr) {
				t.Fatalf("ReadExtents(off=%d, len=%d) = (%d, %v), want (%d, %v)", tc.off, tc.size, n, err, tc.wantN, tc.wantErr)
			}
			if tc.wantN > 0 && !bytes.Equal(buf[:n], payload[tc.off:tc.off+int64(n)]) {
				t.Fatalf("ReadExtents(off=%d, len=%d) content mismatch", tc.off, tc.size)
			}
		})
		t.Run("ExtentReader/"+tc.name, func(t *testing.T) {
			var buf []byte
			if tc.size > 0 {
				buf = make([]byte, tc.size)
			}
			n, err := reader.ReadAt(buf, tc.off)
			if n != tc.wantN || !errors.Is(err, tc.wantErr) {
				t.Fatalf("ExtentReader.ReadAt(off=%d, len=%d) = (%d, %v), want (%d, %v)", tc.off, tc.size, n, err, tc.wantN, tc.wantErr)
			}
			if tc.wantN > 0 && !bytes.Equal(buf[:n], payload[tc.off:tc.off+int64(n)]) {
				t.Fatalf("ExtentReader.ReadAt(off=%d, len=%d) content mismatch", tc.off, tc.size)
			}
		})
	}

	sec := io.NewSectionReader(reader, boundary1-100, 2048)
	secGot, err := io.ReadAll(sec)
	if err != nil || !bytes.Equal(secGot, payload[boundary1-100:boundary1-100+2048]) {
		t.Fatalf("SectionReader over ExtentReader = (len=%d, err=%v)", len(secGot), err)
	}

	emptyReader, err := NewExtentReader(nil, st, nil)
	if err != nil || emptyReader.Size() != 0 {
		t.Fatalf("NewExtentReader(empty) = (%+v, %v), want size=0", emptyReader, err)
	}
	if n, err := emptyReader.ReadAt(make([]byte, 4), 0); n != 0 || !errors.Is(err, io.EOF) {
		t.Fatalf("emptyReader.ReadAt(4, 0) = (%d, %v), want (0, io.EOF)", n, err)
	}
	if n, err := emptyReader.ReadAt(nil, 0); n != 0 || err != nil {
		t.Fatalf("emptyReader.ReadAt(nil, 0) = (%d, %v), want (0, nil)", n, err)
	}

	if _, err := ReadExtents(ctx, nil, withZero, make([]byte, 4), 0); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("ReadExtents(nil store) error = %v, want ErrInvalidInput", err)
	}
	if _, err := ReadExtents(ctx, st, withZero, make([]byte, 4), -1); !errors.Is(err, ErrOutOfRange) {
		t.Fatalf("ReadExtents(off=-1) error = %v, want ErrOutOfRange", err)
	}
	if _, err := NewExtentReader(ctx, nil, withZero); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("NewExtentReader(nil store) error = %v, want ErrInvalidInput", err)
	}
	if _, err := NewExtentReader(ctx, st, []Extent{{Key: "bad/key", Length: 1}}); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("NewExtentReader(invalid key) error = %v, want ErrInvalidInput", err)
	}
	if _, err := reader.ReadAt(make([]byte, 4), -1); !errors.Is(err, ErrOutOfRange) {
		t.Fatalf("ExtentReader.ReadAt(off=-1) error = %v, want ErrOutOfRange", err)
	}

	var nilReader *ExtentReader
	if nilReader.Size() != 0 {
		t.Fatalf("nil ExtentReader.Size() = %d, want 0", nilReader.Size())
	}
	if _, err := nilReader.ReadAt(make([]byte, 4), 0); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("nil ExtentReader.ReadAt() error = %v, want ErrInvalidInput", err)
	}

	canceledCtx, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := ReadExtents(canceledCtx, st, withZero, make([]byte, 4), 0); !errors.Is(err, context.Canceled) {
		t.Fatalf("ReadExtents(canceled) error = %v, want context.Canceled", err)
	}
	canceledReader, err := NewExtentReader(canceledCtx, st, withZero)
	if err != nil {
		t.Fatalf("NewExtentReader(canceled) error = %v", err)
	}
	if _, err := canceledReader.ReadAt(make([]byte, 4), 0); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled ExtentReader.ReadAt() error = %v, want context.Canceled", err)
	}

	truncatedExts := []Extent{{Key: rawExts[2].Key, Offset: 0, Length: rawExts[2].Length + 100}}
	if _, err := ReadExtents(ctx, st, truncatedExts, make([]byte, int(rawExts[2].Length)+100), 0); !errors.Is(err, ErrIntegrityMismatch) {
		t.Fatalf("ReadExtents(truncated physical object) error = %v, want ErrIntegrityMismatch", err)
	}
}

func TestPackingRestartRecoveryResumeMultiActiveShrinkAndMissingFile(t *testing.T) {
	ctx := context.Background()

	t.Run("resume_active_after_close_and_reopen", func(t *testing.T) {
		dir := t.TempDir()
		const maxObjSize int64 = 128 << 10

		st1, err := Open(Options{
			DataDir:         dir,
			ChunkSize:       MinChunkSize,
			MaxObjectSize:   maxObjSize,
			WriteBufferSize: MinWriteBufferSize,
			SyncOnWrite:     BoolPtr(true),
		})
		if err != nil {
			t.Fatalf("Open(1) error = %v", err)
		}

		p1 := packingPattern(40<<10, 51)
		p2 := packingPattern(20<<10, 52)
		ext1, err := st1.Put(ctx, bytes.NewReader(p1))
		if err != nil {
			t.Fatalf("Put(p1) error = %v", err)
		}
		ext2, err := st1.Put(ctx, bytes.NewReader(p2))
		if err != nil {
			t.Fatalf("Put(p2) error = %v", err)
		}
		key1 := ext1[0].Key
		if ext2[0].Key != key1 || ext2[0].Offset != int64(len(p1)) {
			t.Fatalf("Put(p2) = %+v, want appended to %q", ext2, key1)
		}
		if err := st1.Close(); err != nil {
			t.Fatalf("Close(1) error = %v", err)
		}

		st2, err := Open(Options{
			DataDir:         dir,
			ChunkSize:       MinChunkSize,
			MaxObjectSize:   maxObjSize,
			WriteBufferSize: MinWriteBufferSize,
			SyncOnWrite:     BoolPtr(true),
		})
		if err != nil {
			t.Fatalf("Open(2) error = %v", err)
		}
		defer func() {
			_ = st2.Close()
		}()

		p12 := append(append([]byte(nil), p1...), p2...)
		metaBefore, err := st2.Stat(ctx, key1)
		if err != nil {
			t.Fatalf("Stat(reopened) error = %v", err)
		}
		if metaBefore.Size != int64(len(p12)) || metaBefore.CacheState != CacheFull {
			t.Fatalf("Stat(reopened) = %+v, want size=%d FULL", metaBefore, len(p12))
		}

		p3 := packingPattern(30<<10, 53)
		ext3, err := st2.Put(ctx, bytes.NewReader(p3))
		if err != nil {
			t.Fatalf("Put(p3 after restart) error = %v", err)
		}
		if len(ext3) != 1 || ext3[0].Key != key1 || ext3[0].Offset != int64(len(p12)) || ext3[0].Length != int64(len(p3)) {
			t.Fatalf("Put(p3 after restart) = %+v, want resumed append on %q at %d", ext3, key1, len(p12))
		}

		p4 := packingPattern(50<<10, 54)
		ext4, err := st2.Put(ctx, bytes.NewReader(p4))
		if err != nil {
			t.Fatalf("Put(p4 rollover after restart) error = %v", err)
		}
		wantFill := maxObjSize - int64(len(p12)+len(p3))
		if len(ext4) != 2 || ext4[0].Key != key1 || ext4[0].Offset != int64(len(p12)+len(p3)) || ext4[0].Length != wantFill ||
			ext4[1].Key == key1 || ext4[1].Offset != 0 || ext4[1].Length != int64(len(p4))-wantFill {
			t.Fatalf("Put(p4 rollover) = %+v, want [%q:%d+%d, new:0+%d]", ext4, key1, len(p12)+len(p3), wantFill, int64(len(p4))-wantFill)
		}

		fullKey1 := append(append(append([]byte(nil), p12...), p3...), p4[:wantFill]...)
		meta1Final, err := st2.Stat(ctx, key1)
		if err != nil {
			t.Fatalf("Stat(key1 after rollover) error = %v", err)
		}
		if meta1Final.Size != maxObjSize || meta1Final.SHA256 != testSHA256Hex(fullKey1) {
			t.Fatalf("Stat(key1 after rollover) = %+v, want size=%d sha=%s", meta1Final, maxObjSize, testSHA256Hex(fullKey1))
		}

		got4 := make([]byte, len(p4))
		if n, err := ReadExtents(ctx, st2, ext4, got4, 0); err != nil || n != len(p4) || !bytes.Equal(got4, p4) {
			t.Fatalf("ReadExtents(p4) = (%d, %v), match=%v", n, err, bytes.Equal(got4, p4))
		}
	})

	t.Run("legacy_multi_active_objects_auto_archived", func(t *testing.T) {
		dir := t.TempDir()
		if err := os.MkdirAll(filepath.Join(dir, "objects"), 0o755); err != nil {
			t.Fatal(err)
		}

		ms, err := openMetadataStore(filepath.Join(dir, "meta.db"))
		if err != nil {
			t.Fatalf("openMetadataStore() error = %v", err)
		}
		lds := newLocalDataStore(dir, 16)

		type seedObj struct {
			key       ObjectKey
			data      []byte
			createdAt int64
		}
		seeds := []seedObj{
			{key: "legacy-active-1", data: packingPattern(5000, 61), createdAt: 100},
			{key: "legacy-active-2", data: packingPattern(7000, 62), createdAt: 200},
			{key: "legacy-active-3", data: packingPattern(9000, 63), createdAt: 300},
		}

		bmEmpty, err := newFullChunkBitmap(0, MinChunkSize)
		if err != nil {
			t.Fatal(err)
		}
		for _, s := range seeds {
			if err := lds.CreateEmpty(s.key, false); err != nil {
				t.Fatalf("CreateEmpty(%q) error = %v", s.key, err)
			}
			if err := lds.AppendAt(s.key, 0, s.data, false); err != nil {
				t.Fatalf("AppendAt(%q) error = %v", s.key, err)
			}
			if err := ms.PutNew(ctx, objectRecord{
				Key:       s.key,
				Size:      0,
				ChunkSize: MinChunkSize,
				Active:    true,
				Bitmap:    bmEmpty.Clone(),
				CreatedAt: s.createdAt,
			}); err != nil {
				t.Fatalf("PutNew(%q) error = %v", s.key, err)
			}
		}
		_ = lds.Close()
		_ = ms.Close()

		st, err := Open(Options{
			DataDir:       dir,
			ChunkSize:     MinChunkSize,
			MaxObjectSize: 128 << 10,
			SyncOnWrite:   BoolPtr(false),
		})
		if err != nil {
			t.Fatalf("Open(multi-active) error = %v", err)
		}
		defer func() {
			_ = st.Close()
		}()
		ls := st.(*localStore)

		for _, s := range seeds[:2] {
			rec, err := ls.meta.Get(ctx, s.key)
			if err != nil {
				t.Fatalf("meta.Get(%q) error = %v", s.key, err)
			}
			if rec.Active || rec.Size != int64(len(s.data)) || rec.SHA256 != testSHA256Hex(s.data) {
				t.Fatalf("older active %q not archived properly: %+v", s.key, rec)
			}
		}

		activeList, err := ls.meta.ListActive(ctx)
		if err != nil {
			t.Fatalf("ListActive() error = %v", err)
		}
		if len(activeList) != 1 || activeList[0].Key != seeds[2].key {
			t.Fatalf("ListActive() = %+v, want only [%q]", activeList, seeds[2].key)
		}

		extra := packingPattern(1234, 64)
		exts, err := st.Put(ctx, bytes.NewReader(extra))
		if err != nil {
			t.Fatalf("Put(after multi-active recovery) error = %v", err)
		}
		if len(exts) != 1 || exts[0].Key != seeds[2].key || exts[0].Offset != int64(len(seeds[2].data)) {
			t.Fatalf("Put() = %+v, want appended to newest %q at %d", exts, seeds[2].key, len(seeds[2].data))
		}
	})

	t.Run("reopen_with_smaller_max_object_size_auto_archives", func(t *testing.T) {
		dir := t.TempDir()
		st1, err := Open(Options{
			DataDir:         dir,
			ChunkSize:       MinChunkSize,
			MaxObjectSize:   256 << 10,
			WriteBufferSize: MinWriteBufferSize,
			SyncOnWrite:     BoolPtr(false),
		})
		if err != nil {
			t.Fatalf("Open(1) error = %v", err)
		}

		p1 := packingPattern(100<<10, 65)
		ext1, err := st1.Put(ctx, bytes.NewReader(p1))
		if err != nil {
			t.Fatalf("Put(100KiB) error = %v", err)
		}
		key1 := ext1[0].Key
		if err := st1.Close(); err != nil {
			t.Fatalf("Close(1) error = %v", err)
		}

		st2, err := Open(Options{
			DataDir:         dir,
			ChunkSize:       MinChunkSize,
			MaxObjectSize:   MinObjectSize,
			WriteBufferSize: MinWriteBufferSize,
			SyncOnWrite:     BoolPtr(false),
		})
		if err != nil {
			t.Fatalf("Open(smaller MaxObjectSize) error = %v", err)
		}
		defer func() {
			_ = st2.Close()
		}()
		ls2 := st2.(*localStore)

		if got := ls2.keyLocks.len(); got != 0 {
			t.Fatalf("keyLocks after shrink-archive = %d, want 0", got)
		}
		activeList, err := ls2.meta.ListActive(ctx)
		if err != nil || len(activeList) != 0 {
			t.Fatalf("ListActive() after shrink-archive = (%+v, %v), want empty", activeList, err)
		}

		meta1, err := st2.Stat(ctx, key1)
		if err != nil {
			t.Fatalf("Stat(key1) error = %v", err)
		}
		if meta1.Size != int64(len(p1)) || meta1.SHA256 != testSHA256Hex(p1) {
			t.Fatalf("Stat(key1) after shrink-archive = %+v, want size=%d sha=%s", meta1, len(p1), testSHA256Hex(p1))
		}

		p2 := packingPattern(1024, 66)
		ext2, err := st2.Put(ctx, bytes.NewReader(p2))
		if err != nil {
			t.Fatalf("Put(p2) error = %v", err)
		}
		if len(ext2) != 1 || ext2[0].Key == key1 || ext2[0].Offset != 0 {
			t.Fatalf("Put(p2) = %+v, want new object != %q at offset 0", ext2, key1)
		}
	})

	t.Run("reopen_with_missing_active_file_returns_integrity_mismatch", func(t *testing.T) {
		dir := t.TempDir()
		st1, err := Open(Options{
			DataDir:     dir,
			ChunkSize:   MinChunkSize,
			SyncOnWrite: BoolPtr(false),
		})
		if err != nil {
			t.Fatalf("Open(1) error = %v", err)
		}

		ext1, err := st1.Put(ctx, bytes.NewReader(packingPattern(16<<10, 67)))
		if err != nil {
			t.Fatalf("Put() error = %v", err)
		}
		missingKey := ext1[0].Key
		if err := st1.Close(); err != nil {
			t.Fatalf("Close(1) error = %v", err)
		}

		relPath, err := LocalObjectRelPath(missingKey)
		if err != nil {
			t.Fatalf("LocalObjectRelPath() error = %v", err)
		}
		if err := os.Remove(filepath.Join(dir, relPath)); err != nil {
			t.Fatalf("Remove(.data) error = %v", err)
		}

		st2, err := Open(Options{
			DataDir:     dir,
			ChunkSize:   MinChunkSize,
			SyncOnWrite: BoolPtr(false),
		})
		if err != nil {
			t.Fatalf("Open(missing active file) error = %v", err)
		}
		defer func() {
			_ = st2.Close()
		}()

		if _, err := st2.Stat(ctx, missingKey); !errors.Is(err, ErrIntegrityMismatch) {
			t.Fatalf("Stat(missing active file) error = %v, want ErrIntegrityMismatch", err)
		}
		if _, err := st2.ReadAt(ctx, missingKey, make([]byte, 8), 0); !errors.Is(err, ErrIntegrityMismatch) {
			t.Fatalf("ReadAt(missing active file) error = %v, want ErrIntegrityMismatch", err)
		}

		fresh := packingPattern(2048, 68)
		ext2, err := st2.Put(ctx, bytes.NewReader(fresh))
		if err != nil {
			t.Fatalf("Put(fresh after missing active) error = %v", err)
		}
		if len(ext2) != 1 || ext2[0].Key == missingKey || ext2[0].Offset != 0 {
			t.Fatalf("Put(fresh) = %+v, want brand new key != %q", ext2, missingKey)
		}
		got := make([]byte, len(fresh))
		if n, err := ReadExtents(ctx, st2, ext2, got, 0); err != nil || n != len(fresh) || !bytes.Equal(got, fresh) {
			t.Fatalf("ReadExtents(fresh) = (%d, %v), match=%v", n, err, bytes.Equal(got, fresh))
		}
	})

	t.Run("reopen_legacy_db_with_sealed_column_end_to_end", func(t *testing.T) {
		dir := t.TempDir()
		if err := os.MkdirAll(filepath.Join(dir, "objects"), 0o755); err != nil {
			t.Fatal(err)
		}

		sealedKey := ObjectKey("legacy-e2e-sealed")
		sealedData := packingPattern(2048, 70)
		sealedSHA := testSHA256Hex(sealedData)

		unsealedKey := ObjectKey("legacy-e2e-unsealed")
		unsealedData := packingPattern(3072, 71)

		for _, item := range []struct {
			k ObjectKey
			d []byte
		}{
			{sealedKey, sealedData},
			{unsealedKey, unsealedData},
		} {
			rel, err := LocalObjectRelPath(item.k)
			if err != nil {
				t.Fatal(err)
			}
			full := filepath.Join(dir, rel)
			if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(full, item.d, 0o600); err != nil {
				t.Fatal(err)
			}
		}

		rawDB := openRawSQLiteDB(t, filepath.Join(dir, "meta.db"))
		const oldSchema = `
CREATE TABLE objects (
	key          TEXT PRIMARY KEY,
	size         INTEGER NOT NULL,
	chunk_size   INTEGER NOT NULL,
	sha256       TEXT NOT NULL DEFAULT '',
	etag         TEXT NOT NULL DEFAULT '',
	has_remote   INTEGER NOT NULL DEFAULT 0,
	sealed       INTEGER NOT NULL DEFAULT 1,
	bitmap       BLOB NOT NULL,
	cached_bytes INTEGER NOT NULL DEFAULT 0,
	created_at   INTEGER NOT NULL
);`
		if _, err := rawDB.ExecContext(ctx, oldSchema); err != nil {
			_ = rawDB.Close()
			t.Fatal(err)
		}
		if _, err := rawDB.ExecContext(
			ctx,
			`INSERT INTO objects (key, size, chunk_size, sha256, etag, has_remote, sealed, bitmap, cached_bytes, created_at)
			 VALUES
			 (?, ?, ?, ?, '', 0, 1, ?, ?, 100),
			 (?, 0, ?, '', '', 0, 0, ?, 0, 200)`,
			string(sealedKey), int64(len(sealedData)), MinChunkSize, sealedSHA, []byte{0x01}, int64(len(sealedData)),
			string(unsealedKey), MinChunkSize, []byte{},
		); err != nil {
			_ = rawDB.Close()
			t.Fatal(err)
		}
		if err := rawDB.Close(); err != nil {
			t.Fatal(err)
		}

		st, err := Open(Options{
			DataDir:       dir,
			ChunkSize:     MinChunkSize,
			MaxObjectSize: 128 << 10,
			SyncOnWrite:   BoolPtr(false),
		})
		if err != nil {
			t.Fatalf("Open(legacy sealed db) error = %v", err)
		}
		defer func() {
			_ = st.Close()
		}()

		sMeta, err := st.Stat(ctx, sealedKey)
		if err != nil || sMeta.Size != int64(len(sealedData)) || sMeta.SHA256 != sealedSHA {
			t.Fatalf("Stat(sealedKey) = (%+v, %v)", sMeta, err)
		}

		appended := packingPattern(1024, 72)
		exts, err := st.Put(ctx, bytes.NewReader(appended))
		if err != nil {
			t.Fatalf("Put(resumed from sealed=0) error = %v", err)
		}
		if len(exts) != 1 || exts[0].Key != unsealedKey || exts[0].Offset != int64(len(unsealedData)) {
			t.Fatalf("Put(resumed) = %+v, want appended to %q at %d", exts, unsealedKey, len(unsealedData))
		}

		if _, err := st.Put(ctx, bytes.NewReader(nil), WithNewObject()); err != nil {
			t.Fatalf("finalize migrated active error = %v", err)
		}
		uMeta, err := st.Stat(ctx, unsealedKey)
		if err != nil {
			t.Fatalf("Stat(unsealedKey) error = %v", err)
		}
		wantCombined := append(append([]byte(nil), unsealedData...), appended...)
		if uMeta.Size != int64(len(wantCombined)) || uMeta.SHA256 != testSHA256Hex(wantCombined) {
			t.Fatalf("Stat(unsealedKey) = %+v, want size=%d sha=%s", uMeta, len(wantCombined), testSHA256Hex(wantCombined))
		}
	})
}

func TestPackingConcurrentPutReadDeleteStress(t *testing.T) {
	ctx := context.Background()

	type putRecord struct {
		exts    []Extent
		payload []byte
	}

	t.Run("concurrent_put_mixed_options_and_read_integrity", func(t *testing.T) {
		st, err := Open(Options{
			DataDir:         t.TempDir(),
			ChunkSize:       MinChunkSize,
			MaxObjectSize:   MinObjectSize,
			WriteBufferSize: MinWriteBufferSize,
			MaxOpenFiles:    8,
			SyncOnWrite:     BoolPtr(false),
		})
		if err != nil {
			t.Fatalf("Open() error = %v", err)
		}
		ls := st.(*localStore)

		var (
			mu      sync.Mutex
			records []putRecord
			stop    atomic.Bool
			errMu   sync.Mutex
			readErr error
		)
		recordReadErr := func(e error) {
			errMu.Lock()
			if readErr == nil {
				readErr = e
			}
			errMu.Unlock()
		}

		var readWG sync.WaitGroup
		for r := range 4 {
			readWG.Add(1)
			go func(id int) {
				defer readWG.Done()
				iter := 0
				for !stop.Load() {
					mu.Lock()
					nRec := len(records)
					var rec putRecord
					if nRec > 0 {
						rec = records[(iter*7+id)%nRec]
					}
					mu.Unlock()
					iter++
					if nRec == 0 {
						time.Sleep(time.Millisecond)
						continue
					}
					buf := make([]byte, len(rec.payload))
					n, err := ReadExtents(ctx, st, rec.exts, buf, 0)
					if err != nil || n != len(rec.payload) || !bytes.Equal(buf, rec.payload) {
						recordReadErr(fmt.Errorf("reader %d ReadExtents = (%d, %v) match=%v", id, n, err, bytes.Equal(buf, rec.payload)))
						return
					}
				}
			}(r)
		}

		const writers = 8
		const putsPerWriter = 16
		var writeWG sync.WaitGroup
		for w := range writers {
			writeWG.Add(1)
			go func(id int) {
				defer writeWG.Done()
				for i := range putsPerWriter {
					var (
						size int
						opts []PutOption
					)
					switch (id + i) % 6 {
					case 0:
						size = 0
					case 1:
						size = 0
						opts = []PutOption{WithNewObject()}
					case 2:
						size = 1024 + id*131 + i*37
					case 3:
						size = 4096 + i*257
						opts = []PutOption{WithNewObject()}
					case 4:
						size = (80 << 10) + id*513 + i*97
					default:
						size = (140 << 10) + i*73
						if (id+i)%2 == 0 {
							opts = []PutOption{WithNewObject()}
						}
					}
					payload := packingPattern(size, byte(id*17+i))
					exts, err := st.Put(ctx, bytes.NewReader(payload), opts...)
					if err != nil {
						t.Errorf("writer %d iter %d Put(size=%d) error = %v", id, i, size, err)
						return
					}
					if size == 0 {
						if len(exts) != 0 {
							t.Errorf("writer %d iter %d Put(0) returned %+v", id, i, exts)
						}
						continue
					}
					gotSz, err := ExtentsSize(exts)
					if err != nil || gotSz != int64(size) {
						t.Errorf("writer %d iter %d ExtentsSize = (%d, %v), want %d", id, i, gotSz, err, size)
						return
					}
					mu.Lock()
					records = append(records, putRecord{exts: exts, payload: payload})
					mu.Unlock()
				}
			}(w)
		}

		writeWG.Wait()
		stop.Store(true)
		readWG.Wait()

		if readErr != nil {
			t.Fatalf("concurrent reader failed: %v", readErr)
		}
		if len(records) == 0 {
			t.Fatal("expected non-empty records")
		}

		for i, rec := range records {
			er, err := NewExtentReader(ctx, st, rec.exts)
			if err != nil {
				t.Fatalf("record %d NewExtentReader error = %v", i, err)
			}
			buf := make([]byte, len(rec.payload))
			n, err := er.ReadAt(buf, 0)
			if err != nil || n != len(rec.payload) || !bytes.Equal(buf, rec.payload) {
				t.Fatalf("record %d verification failed: (%d, %v) match=%v", i, n, err, bytes.Equal(buf, rec.payload))
			}
		}

		if err := st.Close(); err != nil {
			t.Fatalf("Close() error = %v", err)
		}
		if got := ls.keyLocks.len(); got != 0 {
			t.Fatalf("keyLocks after Close = %d, want 0", got)
		}
	})

	t.Run("concurrent_put_read_and_delete_active", func(t *testing.T) {
		st, err := Open(Options{
			DataDir:         t.TempDir(),
			ChunkSize:       MinChunkSize,
			MaxObjectSize:   MinObjectSize,
			WriteBufferSize: MinWriteBufferSize,
			MaxOpenFiles:    8,
			SyncOnWrite:     BoolPtr(false),
		})
		if err != nil {
			t.Fatalf("Open() error = %v", err)
		}
		ls := st.(*localStore)

		var (
			mu          sync.Mutex
			records     []putRecord
			deletedKeys = make(map[ObjectKey]bool)
			stop        atomic.Bool
			errMu       sync.Mutex
			asyncErr    error
		)
		recordErr := func(e error) {
			errMu.Lock()
			if asyncErr == nil {
				asyncErr = e
			}
			errMu.Unlock()
		}

		var auxWG sync.WaitGroup
		for r := range 4 {
			auxWG.Add(1)
			go func(id int) {
				defer auxWG.Done()
				iter := 0
				for !stop.Load() {
					mu.Lock()
					nRec := len(records)
					var rec putRecord
					if nRec > 0 {
						rec = records[(iter*11+id)%nRec]
					}
					mu.Unlock()
					iter++
					if nRec == 0 {
						time.Sleep(time.Millisecond)
						continue
					}
					buf := make([]byte, len(rec.payload))
					n, err := ReadExtents(ctx, st, rec.exts, buf, 0)
					if err != nil {
						if errors.Is(err, ErrNotFound) {
							continue
						}
						recordErr(fmt.Errorf("reader %d unexpected ReadExtents err = %v", id, err))
						return
					}
					if n != len(rec.payload) || !bytes.Equal(buf, rec.payload) {
						recordErr(fmt.Errorf("reader %d corrupted payload during concurrent Delete", id))
						return
					}
				}
			}(r)
		}

		auxWG.Add(1)
		go func() {
			defer auxWG.Done()
			for !stop.Load() {
				active, err := ls.meta.ListActive(ctx)
				if err != nil {
					recordErr(fmt.Errorf("ListActive error = %v", err))
					return
				}
				for _, rec := range active {
					mu.Lock()
					deletedKeys[rec.Key] = true
					mu.Unlock()
					if err := st.Delete(ctx, rec.Key); err != nil {
						recordErr(fmt.Errorf("Delete(active %q) error = %v", rec.Key, err))
						return
					}
				}
				time.Sleep(3 * time.Millisecond)
			}
		}()

		const writers = 6
		const putsPerWriter = 14
		var writeWG sync.WaitGroup
		for w := range writers {
			writeWG.Add(1)
			go func(id int) {
				defer writeWG.Done()
				for i := range putsPerWriter {
					size := 4096 + ((id*7+i*13)%5)*(20<<10)
					var opts []PutOption
					if (id+i)%4 == 0 {
						opts = []PutOption{WithNewObject()}
					}
					payload := packingPattern(size, byte(id*23+i))
					exts, err := st.Put(ctx, bytes.NewReader(payload), opts...)
					if err != nil {
						recordErr(fmt.Errorf("writer %d iter %d Put error = %v", id, i, err))
						return
					}
					mu.Lock()
					records = append(records, putRecord{exts: exts, payload: payload})
					mu.Unlock()
				}
			}(w)
		}

		writeWG.Wait()
		stop.Store(true)
		auxWG.Wait()

		if asyncErr != nil {
			t.Fatalf("concurrent Put/Read/Delete failed: %v", asyncErr)
		}

		mu.Lock()
		allRecords := append([]putRecord(nil), records...)
		delSnapshot := make(map[ObjectKey]bool, len(deletedKeys))
		for k := range deletedKeys {
			delSnapshot[k] = true
		}
		mu.Unlock()

		for i, rec := range allRecords {
			hasDeleted := false
			for _, ext := range rec.exts {
				if delSnapshot[ext.Key] {
					hasDeleted = true
					break
				}
			}
			if hasDeleted {
				continue
			}
			buf := make([]byte, len(rec.payload))
			n, err := ReadExtents(ctx, st, rec.exts, buf, 0)
			if err != nil || n != len(rec.payload) || !bytes.Equal(buf, rec.payload) {
				t.Fatalf("surviving record %d mismatch: (%d, %v) match=%v", i, n, err, bytes.Equal(buf, rec.payload))
			}
		}

		if err := st.Close(); err != nil {
			t.Fatalf("Close() error = %v", err)
		}
		if got := ls.keyLocks.len(); got != 0 {
			t.Fatalf("keyLocks after Close = %d, want 0", got)
		}
	})
}
