package objectstore_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	_ "modernc.org/sqlite"

	"github.com/starsrc/bowl/internal/objectstore"
	"github.com/starsrc/bowl/internal/objectstore/backend"
	"github.com/starsrc/bowl/internal/objectstore/backend/mem"
)

func sha256HexBytes(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func TestAppendableLifecycleAndConcurrentReads(t *testing.T) {
	ctx := context.Background()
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

	key, err := st.CreateAppendable(ctx)
	if err != nil {
		t.Fatalf("CreateAppendable() error = %v", err)
	}
	parsed, err := uuid.Parse(string(key))
	if err != nil || parsed.Version() != 7 {
		t.Fatalf("CreateAppendable() key = %q (err=%v, ver=%v), want UUIDv7", key, err, parsed.Version())
	}

	meta, err := st.Stat(ctx, key)
	if err != nil {
		t.Fatalf("Stat(initial) error = %v", err)
	}
	if meta.Key != key || meta.Size != 0 || meta.SHA256 != "" || meta.Sealed || meta.CacheState != objectstore.CacheFull || meta.LocalCachedBytes != 0 {
		t.Fatalf("Stat(initial) = %+v, want unsealed empty FULL object", meta)
	}

	const totalChunks = 64
	const chunkLen = 4096
	fullExpected := make([]byte, totalChunks*chunkLen)
	for i := range fullExpected {
		fullExpected[i] = byte((i*31 + i/257 + 13) & 0xff)
	}

	var (
		committedLen atomic.Int64
		doneWriting  atomic.Bool
		readErrMu    sync.Mutex
		firstReadErr error
		wg           sync.WaitGroup
	)
	recordReadErr := func(err error) {
		readErrMu.Lock()
		if firstReadErr == nil {
			firstReadErr = err
		}
		readErrMu.Unlock()
	}

	const readers = 8
	wg.Add(readers)
	for r := range readers {
		go func(id int) {
			defer wg.Done()
			buf := make([]byte, chunkLen*3)
			for !doneWriting.Load() {
				cur := committedLen.Load()
				if cur == 0 {
					n, err := st.ReadAt(ctx, key, buf[:16], 0)
					if err != nil && !errors.Is(err, io.EOF) {
						recordReadErr(err)
						return
					}
					if n > 0 && !bytes.Equal(buf[:n], fullExpected[:n]) {
						recordReadErr(errors.New("prefix mismatch during early concurrent read"))
						return
					}
					continue
				}
				off := int64((id * 997) % int(cur))
				n, err := st.ReadAt(ctx, key, buf, off)
				if err != nil && !errors.Is(err, io.EOF) {
					recordReadErr(err)
					return
				}
				if n > 0 {
					end := off + int64(n)
					if end > int64(len(fullExpected)) || !bytes.Equal(buf[:n], fullExpected[off:end]) {
						recordReadErr(errors.New("torn or corrupted data observed during concurrent append+read"))
						return
					}
				}
			}
		}(r)
	}

	var wantOff int64
	for i := range totalChunks {
		chunk := fullExpected[i*chunkLen : (i+1)*chunkLen]
		off, err := st.Append(ctx, key, chunk)
		if err != nil {
			doneWriting.Store(true)
			wg.Wait()
			t.Fatalf("Append(%d) error = %v", i, err)
		}
		if off != wantOff {
			doneWriting.Store(true)
			wg.Wait()
			t.Fatalf("Append(%d) offset = %d, want %d", i, off, wantOff)
		}
		wantOff += int64(len(chunk))
		committedLen.Store(wantOff)
	}

	sealedMeta, err := st.Seal(ctx, key)
	doneWriting.Store(true)
	wg.Wait()

	if firstReadErr != nil {
		t.Fatalf("concurrent ReadAt failed: %v", firstReadErr)
	}
	if err != nil {
		t.Fatalf("Seal() error = %v", err)
	}

	wantSHA := sha256HexBytes(fullExpected)
	if sealedMeta.Key != key ||
		sealedMeta.Size != int64(len(fullExpected)) ||
		sealedMeta.SHA256 != wantSHA ||
		!sealedMeta.Sealed ||
		sealedMeta.CacheState != objectstore.CacheFull ||
		sealedMeta.LocalCachedBytes != int64(len(fullExpected)) {
		t.Fatalf("Seal() meta = %+v, want size=%d sha=%s sealed=true FULL", sealedMeta, len(fullExpected), wantSHA)
	}

	got := make([]byte, len(fullExpected))
	n, err := st.ReadAt(ctx, key, got, 0)
	if err != nil || n != len(fullExpected) || !bytes.Equal(got, fullExpected) {
		t.Fatalf("ReadAt(full) = (%d, %v), match=%v", n, err, bytes.Equal(got, fullExpected))
	}
}

func TestAppendableZeroByteAppendAndDirectSeal(t *testing.T) {
	ctx := context.Background()
	st, err := objectstore.Open(objectstore.Options{
		DataDir:     t.TempDir(),
		SyncOnWrite: objectstore.BoolPtr(true),
	})
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	defer func() {
		_ = st.Close()
	}()

	key, err := st.CreateAppendable(ctx)
	if err != nil {
		t.Fatalf("CreateAppendable() error = %v", err)
	}

	off, err := st.Append(ctx, key, nil)
	if err != nil || off != 0 {
		t.Fatalf("Append(nil) = (%d, %v), want (0, nil)", off, err)
	}
	off, err = st.Append(ctx, key, []byte{})
	if err != nil || off != 0 {
		t.Fatalf("Append(empty) = (%d, %v), want (0, nil)", off, err)
	}

	buf := make([]byte, 8)
	if n, err := st.ReadAt(ctx, key, buf, 0); n != 0 || !errors.Is(err, io.EOF) {
		t.Fatalf("ReadAt(empty unsealed) = (%d, %v), want (0, io.EOF)", n, err)
	}

	meta, err := st.Seal(ctx, key)
	if err != nil {
		t.Fatalf("Seal(empty) error = %v", err)
	}
	wantEmptySHA := sha256HexBytes(nil)
	if meta.Size != 0 || meta.SHA256 != wantEmptySHA || !meta.Sealed || meta.CacheState != objectstore.CacheFull || meta.LocalCachedBytes != 0 {
		t.Fatalf("Seal(empty) meta = %+v, want size=0 sha=%s sealed=true FULL", meta, wantEmptySHA)
	}

	if _, err := st.Append(ctx, key, nil); !errors.Is(err, objectstore.ErrImmutable) {
		t.Fatalf("Append(nil) after Seal error = %v, want ErrImmutable", err)
	}
}

func TestAppendableCrashRestartRecoveryAndResume(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()

	st1, err := objectstore.Open(objectstore.Options{
		DataDir:     dataDir,
		ChunkSize:   objectstore.MinChunkSize,
		SyncOnWrite: objectstore.BoolPtr(true),
	})
	if err != nil {
		t.Fatalf("Open(1) error = %v", err)
	}

	key, err := st1.CreateAppendable(ctx)
	if err != nil {
		t.Fatalf("CreateAppendable() error = %v", err)
	}
	part1 := bytes.Repeat([]byte("before-crash-segment-"), 4000)
	part2 := bytes.Repeat([]byte("second-segment-"), 2000)
	if off, err := st1.Append(ctx, key, part1); err != nil || off != 0 {
		t.Fatalf("Append(part1) = (%d, %v)", off, err)
	}
	if off, err := st1.Append(ctx, key, part2); err != nil || off != int64(len(part1)) {
		t.Fatalf("Append(part2) = (%d, %v)", off, err)
	}

	emptyKey, err := st1.CreateAppendable(ctx)
	if err != nil {
		t.Fatalf("CreateAppendable(empty) error = %v", err)
	}

	if err := st1.Close(); err != nil {
		t.Fatalf("Close(1) error = %v", err)
	}

	st2, err := objectstore.Open(objectstore.Options{
		DataDir:     dataDir,
		ChunkSize:   objectstore.MinChunkSize,
		SyncOnWrite: objectstore.BoolPtr(true),
	})
	if err != nil {
		t.Fatalf("Open(2) error = %v", err)
	}
	defer func() {
		_ = st2.Close()
	}()

	beforeCrash := append(append([]byte(nil), part1...), part2...)
	meta, err := st2.Stat(ctx, key)
	if err != nil {
		t.Fatalf("Stat(reopened) error = %v", err)
	}
	if meta.Size != int64(len(beforeCrash)) || meta.Sealed || meta.CacheState != objectstore.CacheFull || meta.LocalCachedBytes != int64(len(beforeCrash)) {
		t.Fatalf("Stat(reopened) = %+v, want size=%d sealed=false FULL", meta, len(beforeCrash))
	}

	gotBefore := make([]byte, len(beforeCrash))
	if n, err := st2.ReadAt(ctx, key, gotBefore, 0); err != nil || n != len(beforeCrash) || !bytes.Equal(gotBefore, beforeCrash) {
		t.Fatalf("ReadAt(reopened) = (%d, %v), match=%v", n, err, bytes.Equal(gotBefore, beforeCrash))
	}

	part3 := bytes.Repeat([]byte("after-restart-resume-"), 3000)
	off, err := st2.Append(ctx, key, part3)
	if err != nil {
		t.Fatalf("Append(part3 after restart) error = %v", err)
	}
	if off != int64(len(beforeCrash)) {
		t.Fatalf("Append(part3) offset = %d, want %d", off, len(beforeCrash))
	}

	fullPayload := append(beforeCrash, part3...)
	sealedMeta, err := st2.Seal(ctx, key)
	if err != nil {
		t.Fatalf("Seal(after restart) error = %v", err)
	}
	wantSHA := sha256HexBytes(fullPayload)
	if sealedMeta.Size != int64(len(fullPayload)) || sealedMeta.SHA256 != wantSHA || !sealedMeta.Sealed {
		t.Fatalf("Seal(after restart) = %+v, want size=%d sha=%s sealed=true", sealedMeta, len(fullPayload), wantSHA)
	}

	emptyMeta, err := st2.Stat(ctx, emptyKey)
	if err != nil {
		t.Fatalf("Stat(reopened empty) error = %v", err)
	}
	if emptyMeta.Size != 0 || emptyMeta.Sealed || emptyMeta.CacheState != objectstore.CacheFull {
		t.Fatalf("Stat(reopened empty) = %+v, want size=0 sealed=false FULL", emptyMeta)
	}
	emptySealed, err := st2.Seal(ctx, emptyKey)
	if err != nil {
		t.Fatalf("Seal(reopened empty) error = %v", err)
	}
	if emptySealed.Size != 0 || !emptySealed.Sealed || emptySealed.SHA256 != sha256HexBytes(nil) {
		t.Fatalf("Seal(reopened empty) = %+v", emptySealed)
	}

	if err := st2.Close(); err != nil {
		t.Fatalf("Close(2) error = %v", err)
	}

	st3, err := objectstore.Open(objectstore.Options{
		DataDir:     dataDir,
		ChunkSize:   objectstore.MinChunkSize,
		SyncOnWrite: objectstore.BoolPtr(false),
	})
	if err != nil {
		t.Fatalf("Open(3) error = %v", err)
	}
	defer func() {
		_ = st3.Close()
	}()

	meta3, err := st3.Stat(ctx, key)
	if err != nil {
		t.Fatalf("Stat(3) error = %v", err)
	}
	if meta3 != sealedMeta {
		t.Fatalf("Stat(3) = %+v, want %+v", meta3, sealedMeta)
	}
}

func TestAppendableRestartMissingDataFileError(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()

	st1, err := objectstore.Open(objectstore.Options{
		DataDir:     dataDir,
		SyncOnWrite: objectstore.BoolPtr(false),
	})
	if err != nil {
		t.Fatalf("Open(1) error = %v", err)
	}
	key, err := st1.CreateAppendable(ctx)
	if err != nil {
		t.Fatalf("CreateAppendable() error = %v", err)
	}
	if _, err := st1.Append(ctx, key, []byte("orphan-meta")); err != nil {
		t.Fatalf("Append() error = %v", err)
	}
	if err := st1.Close(); err != nil {
		t.Fatalf("Close(1) error = %v", err)
	}

	relPath, err := objectstore.LocalObjectRelPath(key)
	if err != nil {
		t.Fatalf("LocalObjectRelPath() error = %v", err)
	}
	if err := os.Remove(filepath.Join(dataDir, relPath)); err != nil {
		t.Fatalf("Remove(.data) error = %v", err)
	}

	st2, err := objectstore.Open(objectstore.Options{
		DataDir:     dataDir,
		SyncOnWrite: objectstore.BoolPtr(false),
	})
	if err != nil {
		t.Fatalf("Open(2) error = %v", err)
	}
	defer func() {
		_ = st2.Close()
	}()

	if _, err := st2.Stat(ctx, key); !errors.Is(err, objectstore.ErrIntegrityMismatch) {
		t.Fatalf("Stat(missing .data) error = %v, want ErrIntegrityMismatch", err)
	}
	if _, err := st2.ReadAt(ctx, key, make([]byte, 4), 0); !errors.Is(err, objectstore.ErrIntegrityMismatch) {
		t.Fatalf("ReadAt(missing .data) error = %v, want ErrIntegrityMismatch", err)
	}
	if _, err := st2.Append(ctx, key, []byte("x")); !errors.Is(err, objectstore.ErrIntegrityMismatch) {
		t.Fatalf("Append(missing .data) error = %v, want ErrIntegrityMismatch", err)
	}
	if _, err := st2.Seal(ctx, key); !errors.Is(err, objectstore.ErrIntegrityMismatch) {
		t.Fatalf("Seal(missing .data) error = %v, want ErrIntegrityMismatch", err)
	}
}

func TestSealIdempotencyAndImmutability(t *testing.T) {
	ctx := context.Background()
	remote := mem.New()
	st, err := objectstore.Open(objectstore.Options{
		DataDir:     t.TempDir(),
		Backend:     remote,
		ChunkSize:   objectstore.MinChunkSize,
		SyncOnWrite: objectstore.BoolPtr(false),
	})
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	defer func() {
		_ = st.Close()
	}()

	key, err := st.CreateAppendable(ctx)
	if err != nil {
		t.Fatalf("CreateAppendable() error = %v", err)
	}
	payload := []byte("immutable-after-seal")
	if off, err := st.Append(ctx, key, payload); err != nil || off != 0 {
		t.Fatalf("Append() = (%d, %v)", off, err)
	}

	meta1, err := st.Seal(ctx, key)
	if err != nil {
		t.Fatalf("Seal(1) error = %v", err)
	}
	meta2, err := st.Seal(ctx, key)
	if err != nil {
		t.Fatalf("Seal(2) error = %v", err)
	}
	if meta1 != meta2 {
		t.Fatalf("idempotent Seal mismatch: %+v != %+v", meta1, meta2)
	}

	if _, err := st.Append(ctx, key, []byte("more")); !errors.Is(err, objectstore.ErrImmutable) {
		t.Fatalf("Append after Seal error = %v, want ErrImmutable", err)
	}

	putKey, err := st.Put(ctx, bytes.NewReader([]byte("from-put")))
	if err != nil {
		t.Fatalf("Put() error = %v", err)
	}
	putMeta, err := st.Stat(ctx, putKey)
	if err != nil || !putMeta.Sealed {
		t.Fatalf("Stat(putKey) = (%+v, %v), want Sealed=true", putMeta, err)
	}
	if _, err := st.Append(ctx, putKey, []byte("x")); !errors.Is(err, objectstore.ErrImmutable) {
		t.Fatalf("Append(putKey) error = %v, want ErrImmutable", err)
	}
	putSealed, err := st.Seal(ctx, putKey)
	if err != nil || putSealed != putMeta {
		t.Fatalf("Seal(putKey) = (%+v, %v), want %+v", putSealed, err, putMeta)
	}

	w, err := st.Create(ctx)
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}
	if _, err := w.Write([]byte("from-writer")); err != nil {
		t.Fatalf("Write() error = %v", err)
	}
	writerKey, err := w.Commit()
	if err != nil {
		t.Fatalf("Commit() error = %v", err)
	}
	writerMeta, err := st.Stat(ctx, writerKey)
	if err != nil || !writerMeta.Sealed {
		t.Fatalf("Stat(writerKey) = (%+v, %v), want Sealed=true", writerMeta, err)
	}
	if _, err := st.Append(ctx, writerKey, []byte("x")); !errors.Is(err, objectstore.ErrImmutable) {
		t.Fatalf("Append(writerKey) error = %v, want ErrImmutable", err)
	}

	remoteKey := objectstore.ObjectKey("remote-sealed-object")
	remoteData := []byte("remote-immutable-data")
	rPath, err := objectstore.RemoteObjectKey(remoteKey)
	if err != nil {
		t.Fatalf("RemoteObjectKey() error = %v", err)
	}
	if err := remote.Put(ctx, rPath, bytes.NewReader(remoteData), int64(len(remoteData)), map[string]string{
		backend.MetaSHA256Key: sha256HexBytes(remoteData),
	}); err != nil {
		t.Fatalf("remote.Put() error = %v", err)
	}
	remoteSealed, err := st.Seal(ctx, remoteKey)
	if err != nil {
		t.Fatalf("Seal(remoteKey) error = %v", err)
	}
	if !remoteSealed.Sealed || remoteSealed.Size != int64(len(remoteData)) || remoteSealed.SHA256 != sha256HexBytes(remoteData) {
		t.Fatalf("Seal(remoteKey) = %+v", remoteSealed)
	}
	if _, err := st.Append(ctx, remoteKey, []byte("x")); !errors.Is(err, objectstore.ErrImmutable) {
		t.Fatalf("Append(remoteKey) error = %v, want ErrImmutable", err)
	}

	if _, err := st.Seal(ctx, "missing-key"); !errors.Is(err, objectstore.ErrNotFound) {
		t.Fatalf("Seal(missing) error = %v, want ErrNotFound", err)
	}
	if _, err := st.Append(ctx, "missing-key", []byte("x")); !errors.Is(err, objectstore.ErrNotFound) {
		t.Fatalf("Append(missing) error = %v, want ErrNotFound", err)
	}
}

func TestMaxObjectSizeGuardrailAllWritePaths(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()
	const maxSize int64 = 1024

	st, err := objectstore.Open(objectstore.Options{
		DataDir:       dataDir,
		ChunkSize:     objectstore.MinChunkSize,
		MaxObjectSize: maxSize,
		SyncOnWrite:   objectstore.BoolPtr(false),
	})
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	defer func() {
		_ = st.Close()
	}()

	exact := bytes.Repeat([]byte("A"), int(maxSize))
	overByOne := bytes.Repeat([]byte("B"), int(maxSize)+1)

	putKey, err := st.Put(ctx, bytes.NewReader(exact))
	if err != nil {
		t.Fatalf("Put(exact max) error = %v", err)
	}
	putMeta, err := st.Stat(ctx, putKey)
	if err != nil || putMeta.Size != maxSize || !putMeta.Sealed {
		t.Fatalf("Stat(putKey) = (%+v, %v)", putMeta, err)
	}

	if _, err := st.Put(ctx, bytes.NewReader(overByOne)); !errors.Is(err, objectstore.ErrObjectTooLarge) {
		t.Fatalf("Put(max+1) error = %v, want ErrObjectTooLarge", err)
	}

	w1, err := st.Create(ctx)
	if err != nil {
		t.Fatalf("Create(w1) error = %v", err)
	}
	if n, err := w1.Write(exact[:600]); err != nil || n != 600 {
		t.Fatalf("w1.Write(600) = (%d, %v)", n, err)
	}
	if n, err := w1.Write(exact[600:]); err != nil || n != 424 {
		t.Fatalf("w1.Write(424) = (%d, %v)", n, err)
	}
	w1Key, err := w1.Commit()
	if err != nil {
		t.Fatalf("w1.Commit(exact max) error = %v", err)
	}
	if meta, err := st.Stat(ctx, w1Key); err != nil || meta.Size != maxSize || !meta.Sealed {
		t.Fatalf("Stat(w1Key) = (%+v, %v)", meta, err)
	}

	w2, err := st.Create(ctx)
	if err != nil {
		t.Fatalf("Create(w2) error = %v", err)
	}
	if n, err := w2.Write(exact[:700]); err != nil || n != 700 {
		t.Fatalf("w2.Write(700) = (%d, %v)", n, err)
	}
	if n, err := w2.Write(bytes.Repeat([]byte("C"), 325)); n != 0 || !errors.Is(err, objectstore.ErrObjectTooLarge) {
		t.Fatalf("w2.Write(overflow) = (%d, %v), want (0, ErrObjectTooLarge)", n, err)
	}
	if _, err := w2.Commit(); !errors.Is(err, objectstore.ErrClosed) {
		t.Fatalf("w2.Commit() after overflow error = %v, want ErrClosed", err)
	}
	if err := w2.Close(); err != nil {
		t.Fatalf("w2.Close() after overflow error = %v", err)
	}

	tmpEntries, err := os.ReadDir(filepath.Join(dataDir, "tmp"))
	if err != nil {
		t.Fatalf("ReadDir(tmp) error = %v", err)
	}
	if len(tmpEntries) != 0 {
		t.Fatalf("tmp dir has leftover files after ErrObjectTooLarge: %d", len(tmpEntries))
	}

	appKey, err := st.CreateAppendable(ctx)
	if err != nil {
		t.Fatalf("CreateAppendable() error = %v", err)
	}
	prefix := bytes.Repeat([]byte("X"), 600)
	if off, err := st.Append(ctx, appKey, prefix); err != nil || off != 0 {
		t.Fatalf("Append(600) = (%d, %v)", off, err)
	}

	if _, err := st.Append(ctx, appKey, bytes.Repeat([]byte("Y"), 425)); !errors.Is(err, objectstore.ErrObjectTooLarge) {
		t.Fatalf("Append(425 overflow) error = %v, want ErrObjectTooLarge", err)
	}

	metaAfterReject, err := st.Stat(ctx, appKey)
	if err != nil {
		t.Fatalf("Stat(after rejected Append) error = %v", err)
	}
	if metaAfterReject.Size != 600 || metaAfterReject.Sealed {
		t.Fatalf("Stat(after rejected Append) = %+v, want size=600 sealed=false", metaAfterReject)
	}
	gotPrefix := make([]byte, 700)
	n, err := st.ReadAt(ctx, appKey, gotPrefix, 0)
	if n != 600 || !errors.Is(err, io.EOF) || !bytes.Equal(gotPrefix[:600], prefix) {
		t.Fatalf("ReadAt(after rejected Append) = (%d, %v), intact=%v", n, err, bytes.Equal(gotPrefix[:600], prefix))
	}

	relPath, err := objectstore.LocalObjectRelPath(appKey)
	if err != nil {
		t.Fatalf("LocalObjectRelPath() error = %v", err)
	}
	fi, err := os.Stat(filepath.Join(dataDir, relPath))
	if err != nil {
		t.Fatalf("os.Stat(.data) error = %v", err)
	}
	if fi.Size() != 600 {
		t.Fatalf("on-disk .data size after rejected Append = %d, want 600", fi.Size())
	}

	suffix := bytes.Repeat([]byte("Z"), 424)
	if off, err := st.Append(ctx, appKey, suffix); err != nil || off != 600 {
		t.Fatalf("Append(exact remaining 424) = (%d, %v)", off, err)
	}
	if _, err := st.Append(ctx, appKey, []byte("!")); !errors.Is(err, objectstore.ErrObjectTooLarge) {
		t.Fatalf("Append(1 byte past max) error = %v, want ErrObjectTooLarge", err)
	}

	finalMeta, err := st.Seal(ctx, appKey)
	if err != nil {
		t.Fatalf("Seal(exact max) error = %v", err)
	}
	wantFull := append(append([]byte(nil), prefix...), suffix...)
	if finalMeta.Size != maxSize || finalMeta.SHA256 != sha256HexBytes(wantFull) || !finalMeta.Sealed {
		t.Fatalf("Seal(exact max) = %+v", finalMeta)
	}
}

func TestAppendableDeleteLocalOnlyAndConcurrentReadDrain(t *testing.T) {
	ctx := context.Background()
	remote := mem.New()
	dataDir := t.TempDir()

	st, err := objectstore.Open(objectstore.Options{
		DataDir:     dataDir,
		Backend:     remote,
		ChunkSize:   objectstore.MinChunkSize,
		SyncOnWrite: objectstore.BoolPtr(false),
	})
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	defer func() {
		_ = st.Close()
	}()

	key, err := st.CreateAppendable(ctx)
	if err != nil {
		t.Fatalf("CreateAppendable() error = %v", err)
	}
	data := bytes.Repeat([]byte("local-only-unsealed-"), 1024)
	if _, err := st.Append(ctx, key, data); err != nil {
		t.Fatalf("Append() error = %v", err)
	}

	var stop atomic.Bool
	var unexpectedErrMu sync.Mutex
	var unexpectedErr error
	recordErr := func(err error) {
		unexpectedErrMu.Lock()
		if unexpectedErr == nil {
			unexpectedErr = err
		}
		unexpectedErrMu.Unlock()
	}

	var wg sync.WaitGroup
	const readers = 8
	wg.Add(readers)
	for range readers {
		go func() {
			defer wg.Done()
			buf := make([]byte, 4096)
			for !stop.Load() {
				n, err := st.ReadAt(ctx, key, buf, 0)
				if err == nil || errors.Is(err, io.EOF) {
					if n > 0 && !bytes.Equal(buf[:n], data[:n]) {
						recordErr(errors.New("data corruption during concurrent ReadAt+Delete"))
						return
					}
					continue
				}
				if errors.Is(err, objectstore.ErrNotFound) {
					continue
				}
				recordErr(err)
				return
			}
		}()
	}

	time.Sleep(15 * time.Millisecond)
	if err := st.Delete(ctx, key); err != nil {
		stop.Store(true)
		wg.Wait()
		t.Fatalf("Delete(unsealed) error = %v", err)
	}
	time.Sleep(15 * time.Millisecond)
	stop.Store(true)
	wg.Wait()

	if unexpectedErr != nil {
		t.Fatalf("concurrent ReadAt+Delete error = %v", unexpectedErr)
	}

	stats := remote.Stats()
	if stats.DeleteCalls != 0 || stats.PutCalls != 0 || stats.GetRangeCalls != 0 {
		t.Fatalf("unsealed local object Delete triggered remote calls: %+v", stats)
	}

	relPath, err := objectstore.LocalObjectRelPath(key)
	if err != nil {
		t.Fatalf("LocalObjectRelPath() error = %v", err)
	}
	if _, err := os.Stat(filepath.Join(dataDir, relPath)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("local .data file still exists after Delete: err=%v", err)
	}
	if _, err := st.Stat(ctx, key); !errors.Is(err, objectstore.ErrNotFound) {
		t.Fatalf("Stat(deleted unsealed) error = %v, want ErrNotFound", err)
	}
}

func TestLegacyMetaDBMigrationWithoutSealedColumn(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dataDir, "objects"), 0o755); err != nil {
		t.Fatalf("MkdirAll(objects) error = %v", err)
	}
	if err := os.MkdirAll(filepath.Join(dataDir, "tmp"), 0o755); err != nil {
		t.Fatalf("MkdirAll(tmp) error = %v", err)
	}

	legacyKey := objectstore.ObjectKey("legacy-object-before-phase0")
	legacyData := []byte("legacy-sealed-payload-contents")
	legacySHA := sha256HexBytes(legacyData)

	relPath, err := objectstore.LocalObjectRelPath(legacyKey)
	if err != nil {
		t.Fatalf("LocalObjectRelPath() error = %v", err)
	}
	fullPath := filepath.Join(dataDir, relPath)
	if err := os.MkdirAll(filepath.Dir(fullPath), 0o755); err != nil {
		t.Fatalf("MkdirAll(shard) error = %v", err)
	}
	if err := os.WriteFile(fullPath, legacyData, 0o600); err != nil {
		t.Fatalf("WriteFile(legacy) error = %v", err)
	}

	dbPath := filepath.Join(dataDir, "meta.db")
	slashPath := filepath.ToSlash(dbPath)
	if !strings.HasPrefix(slashPath, "/") {
		slashPath = "/" + slashPath
	}
	dbURI := (&url.URL{Scheme: "file", Path: slashPath}).String()
	rawDB, err := sql.Open("sqlite", dbURI)
	if err != nil {
		t.Fatalf("sql.Open(legacy) error = %v", err)
	}

	const legacyCreateSQL = `
CREATE TABLE objects (
	key          TEXT PRIMARY KEY,
	size         INTEGER NOT NULL,
	chunk_size   INTEGER NOT NULL,
	sha256       TEXT NOT NULL DEFAULT '',
	etag         TEXT NOT NULL DEFAULT '',
	has_remote   INTEGER NOT NULL DEFAULT 0,
	bitmap       BLOB NOT NULL,
	cached_bytes INTEGER NOT NULL DEFAULT 0,
	created_at   INTEGER NOT NULL
);`
	if _, err := rawDB.ExecContext(ctx, legacyCreateSQL); err != nil {
		_ = rawDB.Close()
		t.Fatalf("create legacy objects table error = %v", err)
	}
	if _, err := rawDB.ExecContext(
		ctx,
		`INSERT INTO objects (key, size, chunk_size, sha256, etag, has_remote, bitmap, cached_bytes, created_at)
		 VALUES (?, ?, ?, ?, '', 0, ?, ?, ?)`,
		string(legacyKey),
		int64(len(legacyData)),
		objectstore.MinChunkSize,
		legacySHA,
		[]byte{0x01},
		int64(len(legacyData)),
		time.Now().UnixNano(),
	); err != nil {
		_ = rawDB.Close()
		t.Fatalf("insert legacy object error = %v", err)
	}
	if err := rawDB.Close(); err != nil {
		t.Fatalf("close legacy db error = %v", err)
	}

	st, err := objectstore.Open(objectstore.Options{
		DataDir:     dataDir,
		ChunkSize:   objectstore.MinChunkSize,
		SyncOnWrite: objectstore.BoolPtr(false),
	})
	if err != nil {
		t.Fatalf("Open(legacy meta.db) error = %v", err)
	}

	meta, err := st.Stat(ctx, legacyKey)
	if err != nil {
		_ = st.Close()
		t.Fatalf("Stat(legacyKey) error = %v", err)
	}
	if !meta.Sealed || meta.Size != int64(len(legacyData)) || meta.SHA256 != legacySHA || meta.CacheState != objectstore.CacheFull {
		_ = st.Close()
		t.Fatalf("Stat(legacyKey) = %+v, want Sealed=true size=%d sha=%s FULL", meta, len(legacyData), legacySHA)
	}

	got := make([]byte, len(legacyData))
	if n, err := st.ReadAt(ctx, legacyKey, got, 0); err != nil || n != len(legacyData) || !bytes.Equal(got, legacyData) {
		_ = st.Close()
		t.Fatalf("ReadAt(legacyKey) = (%d, %v), match=%v", n, err, bytes.Equal(got, legacyData))
	}
	if _, err := st.Append(ctx, legacyKey, []byte("no")); !errors.Is(err, objectstore.ErrImmutable) {
		_ = st.Close()
		t.Fatalf("Append(legacyKey) error = %v, want ErrImmutable", err)
	}

	newKey, err := st.CreateAppendable(ctx)
	if err != nil {
		_ = st.Close()
		t.Fatalf("CreateAppendable(migrated db) error = %v", err)
	}
	if _, err := st.Append(ctx, newKey, []byte("migrated-append")); err != nil {
		_ = st.Close()
		t.Fatalf("Append(migrated db) error = %v", err)
	}
	if err := st.Close(); err != nil {
		t.Fatalf("Close(1) error = %v", err)
	}

	st2, err := objectstore.Open(objectstore.Options{
		DataDir:     dataDir,
		ChunkSize:   objectstore.MinChunkSize,
		SyncOnWrite: objectstore.BoolPtr(false),
	})
	if err != nil {
		t.Fatalf("Open(2 after migration) error = %v", err)
	}
	defer func() {
		_ = st2.Close()
	}()

	newMeta, err := st2.Stat(ctx, newKey)
	if err != nil {
		t.Fatalf("Stat(newKey after reopen) error = %v", err)
	}
	if newMeta.Sealed || newMeta.Size != int64(len("migrated-append")) {
		t.Fatalf("Stat(newKey after reopen) = %+v, want unsealed size=%d", newMeta, len("migrated-append"))
	}
}

func TestAppendableConcurrentAppendersSerialized(t *testing.T) {
	ctx := context.Background()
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

	key, err := st.CreateAppendable(ctx)
	if err != nil {
		t.Fatalf("CreateAppendable() error = %v", err)
	}

	const writers = 8
	const writesPerWriter = 16
	const recordSize = 256

	type writtenSpan struct {
		off  int64
		data []byte
	}
	var (
		mu    sync.Mutex
		spans []writtenSpan
		wg    sync.WaitGroup
	)

	wg.Add(writers)
	for w := range writers {
		go func(id int) {
			defer wg.Done()
			for i := range writesPerWriter {
				payload := bytes.Repeat([]byte{byte(id*16 + i)}, recordSize)
				off, err := st.Append(ctx, key, payload)
				if err != nil {
					t.Errorf("worker %d iter %d Append() error = %v", id, i, err)
					return
				}
				mu.Lock()
				spans = append(spans, writtenSpan{off: off, data: payload})
				mu.Unlock()
			}
		}(w)
	}
	wg.Wait()

	wantTotal := int64(writers * writesPerWriter * recordSize)
	meta, err := st.Seal(ctx, key)
	if err != nil {
		t.Fatalf("Seal() error = %v", err)
	}
	if meta.Size != wantTotal {
		t.Fatalf("Seal().Size = %d, want %d", meta.Size, wantTotal)
	}

	full := make([]byte, wantTotal)
	if n, err := st.ReadAt(ctx, key, full, 0); err != nil || int64(n) != wantTotal {
		t.Fatalf("ReadAt(full) = (%d, %v)", n, err)
	}

	seen := make(map[int64]bool, len(spans))
	for _, sp := range spans {
		if sp.off%recordSize != 0 || sp.off < 0 || sp.off+recordSize > wantTotal {
			t.Fatalf("invalid span offset %d", sp.off)
		}
		if seen[sp.off] {
			t.Fatalf("duplicate offset %d assigned to concurrent appenders", sp.off)
		}
		seen[sp.off] = true
		if !bytes.Equal(full[sp.off:sp.off+recordSize], sp.data) {
			t.Fatalf("span at offset %d payload mismatch", sp.off)
		}
	}
	if len(seen) != writers*writesPerWriter {
		t.Fatalf("unique offsets = %d, want %d", len(seen), writers*writesPerWriter)
	}
}

func TestAppendableInputValidationContextAndClosedStore(t *testing.T) {
	st, err := objectstore.Open(objectstore.Options{
		DataDir:       t.TempDir(),
		ChunkSize:     objectstore.MinChunkSize,
		MaxObjectSize: 100 << 10,
		SyncOnWrite:   objectstore.BoolPtr(false),
	})
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}

	streamExact := bytes.Repeat([]byte("S"), 100<<10)
	if _, err := st.Put(context.Background(), bytes.NewReader(streamExact)); err != nil {
		t.Fatalf("Put(100KiB exact) error = %v", err)
	}
	streamOver := bytes.Repeat([]byte("S"), (100<<10)+1)
	if _, err := st.Put(context.Background(), bytes.NewReader(streamOver)); !errors.Is(err, objectstore.ErrObjectTooLarge) {
		t.Fatalf("Put(100KiB+1) error = %v, want ErrObjectTooLarge", err)
	}

	key, err := st.CreateAppendable(nil)
	if err != nil {
		t.Fatalf("CreateAppendable(nil) error = %v", err)
	}
	if off, err := st.Append(nil, key, []byte("ok")); err != nil || off != 0 {
		t.Fatalf("Append(nil) = (%d, %v)", off, err)
	}
	if meta, err := st.Seal(nil, key); err != nil || !meta.Sealed || meta.Size != 2 {
		t.Fatalf("Seal(nil) = (%+v, %v)", meta, err)
	}

	if _, err := st.Append(context.Background(), "bad/key", []byte("x")); !errors.Is(err, objectstore.ErrInvalidInput) {
		t.Fatalf("Append(bad/key) error = %v, want ErrInvalidInput", err)
	}
	if _, err := st.Seal(context.Background(), "bad/key"); !errors.Is(err, objectstore.ErrInvalidInput) {
		t.Fatalf("Seal(bad/key) error = %v, want ErrInvalidInput", err)
	}

	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := st.CreateAppendable(canceledCtx); !errors.Is(err, context.Canceled) {
		t.Fatalf("CreateAppendable(canceled) error = %v, want context.Canceled", err)
	}
	if _, err := st.Append(canceledCtx, key, []byte("x")); !errors.Is(err, context.Canceled) {
		t.Fatalf("Append(canceled) error = %v, want context.Canceled", err)
	}
	if _, err := st.Seal(canceledCtx, key); !errors.Is(err, context.Canceled) {
		t.Fatalf("Seal(canceled) error = %v, want context.Canceled", err)
	}

	if err := st.Close(); err != nil {
		t.Fatalf("Close() error = %v", err)
	}
	if _, err := st.CreateAppendable(context.Background()); !errors.Is(err, objectstore.ErrClosed) {
		t.Fatalf("CreateAppendable(closed) error = %v, want ErrClosed", err)
	}
	if _, err := st.Append(context.Background(), key, []byte("x")); !errors.Is(err, objectstore.ErrClosed) {
		t.Fatalf("Append(closed) error = %v, want ErrClosed", err)
	}
	if _, err := st.Seal(context.Background(), key); !errors.Is(err, objectstore.ErrClosed) {
		t.Fatalf("Seal(closed) error = %v, want ErrClosed", err)
	}
}
