package objectstore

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
	"testing"
	"time"

	_ "modernc.org/sqlite"
)

func testSHA256Hex(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func openRawSQLiteDB(t *testing.T, dbPath string) *sql.DB {
	t.Helper()
	slashPath := filepath.ToSlash(dbPath)
	if !strings.HasPrefix(slashPath, "/") {
		slashPath = "/" + slashPath
	}
	dbURI := (&url.URL{Scheme: "file", Path: slashPath}).String()
	db, err := sql.Open("sqlite", dbURI)
	if err != nil {
		t.Fatalf("sql.Open(%q) error = %v", dbPath, err)
	}
	return db
}

func TestMetadataStoreConcurrentMarkChunkCachedAndInsertIfAbsent(t *testing.T) {
	dir := t.TempDir()
	ms, err := openMetadataStore(filepath.Join(dir, "meta.db"))
	if err != nil {
		t.Fatalf("openMetadataStore() error = %v", err)
	}
	defer ms.Close()

	ctx := context.Background()

	if _, err := ms.readDB.ExecContext(ctx, "DELETE FROM objects"); err == nil {
		t.Fatal("readDB unexpectedly allowed write statement")
	}

	const chunkSize int64 = MinChunkSize
	const numChunks = 32
	const objSize = chunkSize*(numChunks-1) + 12345
	key := ObjectKey("concurrent-bitmap-key")

	var insertWG sync.WaitGroup
	inserted := make([]objectRecord, 16)
	insertErrs := make([]error, 16)
	for i := range 16 {
		insertWG.Add(1)
		go func(idx int) {
			defer insertWG.Done()
			bm, err := newEmptyChunkBitmap(objSize, chunkSize)
			if err != nil {
				insertErrs[idx] = err
				return
			}
			rec := objectRecord{
				Key:       key,
				Size:      objSize,
				ChunkSize: chunkSize,
				ETag:      "etag",
				HasRemote: true,
				Active:    false,
				Bitmap:    bm,
				CreatedAt: int64(1000 + idx),
			}
			inserted[idx], insertErrs[idx] = ms.InsertIfAbsent(ctx, rec)
		}(i)
	}
	insertWG.Wait()

	var convergedCreatedAt int64
	for i := range 16 {
		if insertErrs[i] != nil {
			t.Fatalf("InsertIfAbsent(%d) error = %v", i, insertErrs[i])
		}
		if i == 0 {
			convergedCreatedAt = inserted[i].CreatedAt
		} else if inserted[i].CreatedAt != convergedCreatedAt {
			t.Fatalf("InsertIfAbsent(%d) did not converge: got createdAt=%d, want %d", i, inserted[i].CreatedAt, convergedCreatedAt)
		}
	}

	var markWG sync.WaitGroup
	markErrs := make([]error, numChunks)
	for idx := range numChunks {
		markWG.Add(1)
		go func(chunkIdx int) {
			defer markWG.Done()
			_, markErrs[chunkIdx] = ms.MarkChunkCached(ctx, key, chunkIdx)
		}(idx)
	}
	markWG.Wait()

	for idx, err := range markErrs {
		if err != nil {
			t.Fatalf("MarkChunkCached(%d) error = %v", idx, err)
		}
	}

	got, err := ms.Get(ctx, key)
	if err != nil {
		t.Fatalf("Get() error = %v", err)
	}
	if !got.Bitmap.IsFull() || got.Bitmap.CacheState() != CacheFull || got.CachedBytes != objSize || got.Active {
		t.Fatalf("after concurrent MarkChunkCached: state=%q cached=%d active=%v want=%d", got.Bitmap.CacheState(), got.CachedBytes, got.Active, objSize)
	}

	if _, err := ms.MarkChunkCached(ctx, "missing-key", 0); !errors.Is(err, ErrNotFound) {
		t.Fatalf("MarkChunkCached(missing) error = %v, want ErrNotFound", err)
	}
}

func TestMetadataStoreListActiveFinalizeAndMigration(t *testing.T) {
	ctx := context.Background()

	t.Run("list_active_and_finalize", func(t *testing.T) {
		ms, err := openMetadataStore(filepath.Join(t.TempDir(), "meta.db"))
		if err != nil {
			t.Fatalf("openMetadataStore() error = %v", err)
		}
		defer ms.Close()

		bmEmpty, err := newFullChunkBitmap(0, MinChunkSize)
		if err != nil {
			t.Fatal(err)
		}
		bmFinal, err := newFullChunkBitmap(512, MinChunkSize)
		if err != nil {
			t.Fatal(err)
		}

		records := []objectRecord{
			{Key: "active-b", Size: 0, ChunkSize: MinChunkSize, Active: true, Bitmap: bmEmpty, CreatedAt: 200},
			{Key: "active-a", Size: 0, ChunkSize: MinChunkSize, Active: true, Bitmap: bmEmpty, CreatedAt: 200},
			{Key: "active-early", Size: 0, ChunkSize: MinChunkSize, Active: true, Bitmap: bmEmpty, CreatedAt: 100},
			{Key: "finalized-obj", Size: 512, ChunkSize: MinChunkSize, SHA256: "sha-done", Active: false, Bitmap: bmFinal, CachedBytes: 512, CreatedAt: 50},
		}
		for _, rec := range records {
			if err := ms.PutNew(ctx, rec); err != nil {
				t.Fatalf("PutNew(%q) error = %v", rec.Key, err)
			}
		}

		activeList, err := ms.ListActive(ctx)
		if err != nil {
			t.Fatalf("ListActive() error = %v", err)
		}
		wantOrder := []ObjectKey{"active-early", "active-a", "active-b"}
		if len(activeList) != len(wantOrder) {
			t.Fatalf("ListActive() len = %d, want %d", len(activeList), len(wantOrder))
		}
		for i, wantKey := range wantOrder {
			if activeList[i].Key != wantKey || !activeList[i].Active {
				t.Fatalf("ListActive()[%d] = %+v, want key=%q active=true", i, activeList[i], wantKey)
			}
		}

		bmFin, err := newFullChunkBitmap(2048, MinChunkSize)
		if err != nil {
			t.Fatal(err)
		}
		finRec := objectRecord{
			Key:         "active-a",
			Size:        2048,
			ChunkSize:   MinChunkSize,
			SHA256:      "finalized-sha256",
			ETag:        "finalized-etag",
			HasRemote:   true,
			Active:      false,
			Bitmap:      bmFin,
			CachedBytes: 2048,
		}
		if err := ms.FinalizeActive(ctx, finRec); err != nil {
			t.Fatalf("FinalizeActive(active-a) error = %v", err)
		}

		got, err := ms.Get(ctx, "active-a")
		if err != nil {
			t.Fatalf("Get(active-a) error = %v", err)
		}
		if got.Active || got.Size != 2048 || got.SHA256 != "finalized-sha256" || got.ETag != "finalized-etag" || !got.HasRemote || got.CachedBytes != 2048 {
			t.Fatalf("Get(active-a) after FinalizeActive = %+v", got)
		}

		remaining, err := ms.ListActive(ctx)
		if err != nil {
			t.Fatalf("ListActive(after finalize) error = %v", err)
		}
		if len(remaining) != 2 || remaining[0].Key != "active-early" || remaining[1].Key != "active-b" {
			t.Fatalf("ListActive(after finalize) = %+v, want [active-early active-b]", remaining)
		}

		missingRec := finRec
		missingRec.Key = "non-existent"
		if err := ms.FinalizeActive(ctx, missingRec); !errors.Is(err, ErrNotFound) {
			t.Fatalf("FinalizeActive(missing) error = %v, want ErrNotFound", err)
		}
	})

	t.Run("migrate_legacy_without_sealed_or_active", func(t *testing.T) {
		dbPath := filepath.Join(t.TempDir(), "meta.db")
		rawDB := openRawSQLiteDB(t, dbPath)
		const legacySQL = `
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
		if _, err := rawDB.ExecContext(ctx, legacySQL); err != nil {
			_ = rawDB.Close()
			t.Fatalf("create legacy table error = %v", err)
		}
		if _, err := rawDB.ExecContext(
			ctx,
			`INSERT INTO objects (key, size, chunk_size, sha256, etag, has_remote, bitmap, cached_bytes, created_at)
			 VALUES ('legacy-v0', 128, ?, 'sha-v0', '', 0, ?, 128, 100)`,
			MinChunkSize,
			[]byte{0x01},
		); err != nil {
			_ = rawDB.Close()
			t.Fatalf("insert legacy row error = %v", err)
		}
		if err := rawDB.Close(); err != nil {
			t.Fatalf("rawDB.Close() error = %v", err)
		}

		ms, err := openMetadataStore(dbPath)
		if err != nil {
			t.Fatalf("openMetadataStore(legacy v0) error = %v", err)
		}
		defer ms.Close()

		got, err := ms.Get(ctx, "legacy-v0")
		if err != nil {
			t.Fatalf("Get(legacy-v0) error = %v", err)
		}
		if got.Active || got.Size != 128 || got.SHA256 != "sha-v0" {
			t.Fatalf("Get(legacy-v0) = %+v, want Active=false Size=128", got)
		}
		active, err := ms.ListActive(ctx)
		if err != nil {
			t.Fatalf("ListActive() error = %v", err)
		}
		if len(active) != 0 {
			t.Fatalf("ListActive() = %+v, want empty", active)
		}
	})

	t.Run("migrate_legacy_sealed_column_to_active", func(t *testing.T) {
		dbPath := filepath.Join(t.TempDir(), "meta.db")
		rawDB := openRawSQLiteDB(t, dbPath)
		const sealedSchemaSQL = `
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
		if _, err := rawDB.ExecContext(ctx, sealedSchemaSQL); err != nil {
			_ = rawDB.Close()
			t.Fatalf("create sealed table error = %v", err)
		}
		if _, err := rawDB.ExecContext(
			ctx,
			`INSERT INTO objects (key, size, chunk_size, sha256, etag, has_remote, sealed, bitmap, cached_bytes, created_at)
			 VALUES
			 ('was-sealed', 256, ?, 'sha-sealed', '', 0, 1, ?, 256, 100),
			 ('was-unsealed', 0, ?, '', '', 0, 0, ?, 0, 200)`,
			MinChunkSize,
			[]byte{0x01},
			MinChunkSize,
			[]byte{},
		); err != nil {
			_ = rawDB.Close()
			t.Fatalf("insert sealed rows error = %v", err)
		}
		if err := rawDB.Close(); err != nil {
			t.Fatalf("rawDB.Close() error = %v", err)
		}

		ms, err := openMetadataStore(dbPath)
		if err != nil {
			t.Fatalf("openMetadataStore(sealed migration) error = %v", err)
		}
		defer ms.Close()

		sealedRec, err := ms.Get(ctx, "was-sealed")
		if err != nil {
			t.Fatalf("Get(was-sealed) error = %v", err)
		}
		if sealedRec.Active || sealedRec.Size != 256 || sealedRec.SHA256 != "sha-sealed" {
			t.Fatalf("Get(was-sealed) = %+v, want Active=false", sealedRec)
		}

		unsealedRec, err := ms.Get(ctx, "was-unsealed")
		if err != nil {
			t.Fatalf("Get(was-unsealed) error = %v", err)
		}
		if !unsealedRec.Active {
			t.Fatalf("Get(was-unsealed) = %+v, want Active=true", unsealedRec)
		}

		active, err := ms.ListActive(ctx)
		if err != nil {
			t.Fatalf("ListActive() error = %v", err)
		}
		if len(active) != 1 || active[0].Key != "was-unsealed" {
			t.Fatalf("ListActive() = %+v, want [was-unsealed]", active)
		}
	})
}

func TestLocalDataStoreRefcountedEvictionAndHashPrefix(t *testing.T) {
	dir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dir, "objects"), 0o755); err != nil {
		t.Fatal(err)
	}

	lds := newLocalDataStore(dir, 2)
	defer lds.Close()

	k1 := ObjectKey("fd-obj-1")
	k2 := ObjectKey("fd-obj-2")
	k3 := ObjectKey("fd-obj-3")
	data1 := bytes.Repeat([]byte("a"), 4096)
	data2 := bytes.Repeat([]byte("b"), 4096)
	data3 := bytes.Repeat([]byte("c"), 4096)

	if err := lds.WriteChunk(k1, 0, data1, false); err != nil {
		t.Fatalf("WriteChunk(k1) error = %v", err)
	}
	if err := lds.WriteChunk(k2, 0, data2, false); err != nil {
		t.Fatalf("WriteChunk(k2) error = %v", err)
	}

	entry1, err := lds.acquireFD(k1, false)
	if err != nil {
		t.Fatalf("acquireFD(k1) error = %v", err)
	}

	if err := lds.WriteChunk(k3, 0, data3, false); err != nil {
		t.Fatalf("WriteChunk(k3) error = %v", err)
	}
	if err := lds.Remove(k1); err != nil {
		t.Fatalf("Remove(k1) while active ref held error = %v", err)
	}

	buf := make([]byte, len(data1))
	n, err := entry1.file.ReadAt(buf, 0)
	if err != nil || n != len(data1) || !bytes.Equal(buf, data1) {
		t.Fatalf("active FD ReadAt after Remove = (%d, %v)", n, err)
	}
	lds.releaseFD(entry1)

	if !entry1.closed {
		t.Fatal("evicted FD was not closed after final releaseFD")
	}

	if _, err := lds.ReadAt(k1, buf, 0); !errors.Is(err, ErrNotFound) {
		t.Fatalf("ReadAt(removed k1) error = %v, want ErrNotFound", err)
	}

	k4 := ObjectKey("hash-prefix-obj")
	if err := lds.CreateEmpty(k4, false); err != nil {
		t.Fatalf("CreateEmpty(k4) error = %v", err)
	}
	partA := bytes.Repeat([]byte("X"), 40000)
	partB := bytes.Repeat([]byte("Y"), 25000)
	if err := lds.AppendAt(k4, 0, partA, false); err != nil {
		t.Fatalf("AppendAt(partA) error = %v", err)
	}
	if err := lds.AppendAt(k4, int64(len(partA)), partB, true); err != nil {
		t.Fatalf("AppendAt(partB) error = %v", err)
	}
	if err := lds.SyncFile(k4); err != nil {
		t.Fatalf("SyncFile(k4) error = %v", err)
	}

	ctx := context.Background()
	h0, err := lds.HashPrefix(ctx, k4, 0)
	if err != nil {
		t.Fatalf("HashPrefix(0) error = %v", err)
	}
	if got := hex.EncodeToString(h0.Sum(nil)); got != testSHA256Hex(nil) {
		t.Fatalf("HashPrefix(0) = %s, want %s", got, testSHA256Hex(nil))
	}

	hPart, err := lds.HashPrefix(ctx, k4, int64(len(partA)))
	if err != nil {
		t.Fatalf("HashPrefix(partA) error = %v", err)
	}
	if got := hex.EncodeToString(hPart.Sum(nil)); got != testSHA256Hex(partA) {
		t.Fatalf("HashPrefix(partA) = %s, want %s", got, testSHA256Hex(partA))
	}

	full := append(append([]byte(nil), partA...), partB...)
	hFull, err := lds.HashPrefix(ctx, k4, int64(len(full)))
	if err != nil {
		t.Fatalf("HashPrefix(full) error = %v", err)
	}
	if got := hex.EncodeToString(hFull.Sum(nil)); got != testSHA256Hex(full) {
		t.Fatalf("HashPrefix(full) = %s, want %s", got, testSHA256Hex(full))
	}

	if _, err := lds.HashPrefix(ctx, k4, int64(len(full))+1); !errors.Is(err, ErrIntegrityMismatch) {
		t.Fatalf("HashPrefix(too large) error = %v, want ErrIntegrityMismatch", err)
	}
	if _, err := lds.HashPrefix(ctx, k4, -1); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("HashPrefix(-1) error = %v, want ErrInvalidInput", err)
	}

	canceledCtx, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := lds.HashPrefix(canceledCtx, k4, int64(len(full))); !errors.Is(err, context.Canceled) {
		t.Fatalf("HashPrefix(canceled) error = %v, want context.Canceled", err)
	}
}

func TestKeyLockTableNoLeak(t *testing.T) {
	st, err := Open(Options{
		DataDir:       t.TempDir(),
		ChunkSize:     MinChunkSize,
		MaxObjectSize: MinObjectSize,
		SyncOnWrite:   BoolPtr(false),
	})
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	defer st.Close()

	ls := st.(*localStore)
	ctx := context.Background()

	if got := ls.keyLocks.len(); got != 0 {
		t.Fatalf("initial keyLocks = %d, want 0", got)
	}

	ext1, err := st.Put(ctx, bytes.NewReader([]byte("hello world")))
	if err != nil {
		t.Fatalf("Put(1) error = %v", err)
	}
	if len(ext1) != 1 {
		t.Fatalf("Put(1) extents = %+v, want 1", ext1)
	}
	key1 := ext1[0].Key
	if got := ls.keyLocks.len(); got != 1 {
		t.Fatalf("keyLocks with active object = %d, want 1", got)
	}

	if _, err := st.Stat(ctx, key1); err != nil {
		t.Fatalf("Stat() error = %v", err)
	}
	if _, err := st.ReadAt(ctx, key1, make([]byte, 5), 0); err != nil {
		t.Fatalf("ReadAt() error = %v", err)
	}
	if got := ls.keyLocks.len(); got != 1 {
		t.Fatalf("keyLocks after Stat/ReadAt = %d, want 1", got)
	}

	ext2, err := st.Put(ctx, bytes.NewReader([]byte("second-obj")), WithNewObject())
	if err != nil {
		t.Fatalf("Put(WithNewObject) error = %v", err)
	}
	if len(ext2) != 1 || ext2[0].Key == key1 {
		t.Fatalf("Put(WithNewObject) = %+v, want new key != %q", ext2, key1)
	}
	if got := ls.keyLocks.len(); got != 1 {
		t.Fatalf("keyLocks after switching active = %d, want 1", got)
	}

	fillRem := make([]byte, int(MinObjectSize)-int(ext2[0].Length))
	if _, err := st.Put(ctx, bytes.NewReader(fillRem)); err != nil {
		t.Fatalf("Put(fill active to max) error = %v", err)
	}
	if got := ls.keyLocks.len(); got != 0 {
		t.Fatalf("keyLocks after active auto-finalized = %d, want 0", got)
	}

	ext3, err := st.Put(ctx, bytes.NewReader([]byte("delete-while-active")))
	if err != nil {
		t.Fatalf("Put(3) error = %v", err)
	}
	if got := ls.keyLocks.len(); got != 1 {
		t.Fatalf("keyLocks before Delete(active) = %d, want 1", got)
	}
	if err := st.Delete(ctx, ext3[0].Key); err != nil {
		t.Fatalf("Delete(active) error = %v", err)
	}
	if got := ls.keyLocks.len(); got != 0 {
		t.Fatalf("keyLocks after Delete(active) = %d, want 0", got)
	}

	if _, err := st.Put(ctx, bytes.NewReader([]byte("hold-until-close"))); err != nil {
		t.Fatalf("Put(4) error = %v", err)
	}
	if got := ls.keyLocks.len(); got != 1 {
		t.Fatalf("keyLocks before Close = %d, want 1", got)
	}
	if err := st.Close(); err != nil {
		t.Fatalf("Close() error = %v", err)
	}
	if got := ls.keyLocks.len(); got != 0 {
		t.Fatalf("keyLocks after Close = %d, want 0", got)
	}
}

func TestPutCleansLocalFileWhenMetadataCommitFails(t *testing.T) {
	dir := t.TempDir()
	st, err := Open(Options{
		DataDir:     dir,
		ChunkSize:   MinChunkSize,
		SyncOnWrite: BoolPtr(false),
	})
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	defer st.Close()

	ls := st.(*localStore)
	if _, err := ls.meta.writeDB.ExecContext(context.Background(), "DROP TABLE objects"); err != nil {
		t.Fatalf("DROP TABLE objects error = %v", err)
	}

	if _, err := st.Put(context.Background(), bytes.NewReader(bytes.Repeat([]byte("z"), 4096))); err == nil {
		t.Fatal("Put() succeeded despite missing objects table, want error")
	}

	var leftoverFiles []string
	walkErr := filepath.WalkDir(filepath.Join(dir, "objects"), func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if !d.IsDir() {
			leftoverFiles = append(leftoverFiles, path)
		}
		return nil
	})
	if walkErr != nil {
		t.Fatalf("WalkDir(objects) error = %v", walkErr)
	}
	if len(leftoverFiles) != 0 {
		t.Fatalf("Put left orphan local files after metadata commit failure: %v", leftoverFiles)
	}

	if _, err := os.Stat(filepath.Join(dir, "tmp")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("unexpected tmp dir exists: err=%v", err)
	}
	if got := ls.keyLocks.len(); got != 0 {
		t.Fatalf("keyLocks leaked %d entries after metadata commit failure, want 0", got)
	}
}

func TestMetadataStoreNilContext(t *testing.T) {
	ms, err := openMetadataStore(filepath.Join(t.TempDir(), "meta.db"))
	if err != nil {
		t.Fatalf("openMetadataStore() error = %v", err)
	}
	defer ms.Close()

	bm1, err := newFullChunkBitmap(1024, MinChunkSize)
	if err != nil {
		t.Fatalf("newFullChunkBitmap() error = %v", err)
	}
	rec1 := objectRecord{
		Key:       "nil-ctx-put",
		Size:      1024,
		ChunkSize: MinChunkSize,
		Active:    true,
		Bitmap:    bm1,
	}
	if err := ms.PutNew(nil, rec1); err != nil {
		t.Fatalf("PutNew(nil) error = %v", err)
	}
	if _, err := ms.Get(nil, rec1.Key); err != nil {
		t.Fatalf("Get(nil) error = %v", err)
	}
	active, err := ms.ListActive(nil)
	if err != nil || len(active) != 1 || active[0].Key != rec1.Key {
		t.Fatalf("ListActive(nil) = (%+v, %v), want [%q]", active, err, rec1.Key)
	}
	rec1.Active = false
	rec1.SHA256 = "done-sha"
	rec1.CachedBytes = 1024
	if err := ms.FinalizeActive(nil, rec1); err != nil {
		t.Fatalf("FinalizeActive(nil) error = %v", err)
	}

	bm2, err := newEmptyChunkBitmap(MinChunkSize, MinChunkSize)
	if err != nil {
		t.Fatalf("newEmptyChunkBitmap() error = %v", err)
	}
	rec2 := objectRecord{
		Key:       "nil-ctx-insert",
		Size:      MinChunkSize,
		ChunkSize: MinChunkSize,
		HasRemote: true,
		Active:    false,
		Bitmap:    bm2,
	}
	if _, err := ms.InsertIfAbsent(nil, rec2); err != nil {
		t.Fatalf("InsertIfAbsent(nil) error = %v", err)
	}
	updated, err := ms.MarkChunkCached(nil, rec2.Key, 0)
	if err != nil {
		t.Fatalf("MarkChunkCached(nil) error = %v", err)
	}
	if !updated.Bitmap.IsFull() {
		t.Fatalf("MarkChunkCached(nil) did not mark chunk 0")
	}
	if err := ms.Delete(nil, rec1.Key); err != nil {
		t.Fatalf("Delete(nil) error = %v", err)
	}
}

func TestMetaCacheMergePreservesFinalizedAndMonotonicSize(t *testing.T) {
	cache := newMetaCache(16)
	key := ObjectKey("merge-monotonic-key")

	bm100, err := newFullChunkBitmap(100, MinChunkSize)
	if err != nil {
		t.Fatal(err)
	}
	bm200, err := newFullChunkBitmap(200, MinChunkSize)
	if err != nil {
		t.Fatal(err)
	}
	bm250, err := newFullChunkBitmap(250, MinChunkSize)
	if err != nil {
		t.Fatal(err)
	}

	cache.put(objectRecord{
		Key:         key,
		Size:        200,
		ChunkSize:   MinChunkSize,
		Active:      true,
		Bitmap:      bm200,
		CachedBytes: 200,
	})
	cache.mergeIf(objectRecord{
		Key:         key,
		Size:        100,
		ChunkSize:   MinChunkSize,
		Active:      true,
		Bitmap:      bm100,
		CachedBytes: 100,
	}, nil)
	got, ok := cache.get(key)
	if !ok || got.Size != 200 || !got.Active {
		t.Fatalf("after stale active merge: ok=%v rec=%+v, want size=200 active=true", ok, got)
	}

	cache.mergeIf(objectRecord{
		Key:         key,
		Size:        250,
		ChunkSize:   MinChunkSize,
		Active:      true,
		Bitmap:      bm250,
		CachedBytes: 250,
	}, nil)
	got, ok = cache.get(key)
	if !ok || got.Size != 250 || !got.Active {
		t.Fatalf("after larger active merge: ok=%v rec=%+v, want size=250 active=true", ok, got)
	}

	cache.mergeIf(objectRecord{
		Key:         key,
		Size:        250,
		ChunkSize:   MinChunkSize,
		SHA256:      "finalized-sha",
		Active:      false,
		Bitmap:      bm250,
		CachedBytes: 250,
	}, nil)
	got, ok = cache.get(key)
	if !ok || got.Active || got.SHA256 != "finalized-sha" {
		t.Fatalf("after finalized upgrade merge: ok=%v rec=%+v, want active=false", ok, got)
	}

	cache.mergeIf(objectRecord{
		Key:         key,
		Size:        300,
		ChunkSize:   MinChunkSize,
		Active:      true,
		Bitmap:      bm250,
		CachedBytes: 250,
	}, nil)
	got, ok = cache.get(key)
	if !ok || got.Active || got.Size != 250 || got.SHA256 != "finalized-sha" {
		t.Fatalf("after stale active merge over finalized: ok=%v rec=%+v, want active=false size=250", ok, got)
	}

	cache.mergeIf(objectRecord{
		Key:         key,
		Size:        250,
		ChunkSize:   MinChunkSize,
		ETag:        "etag-1",
		HasRemote:   true,
		Active:      false,
		Bitmap:      bm250,
		CachedBytes: 250,
	}, func() bool { return false })
	got, ok = cache.get(key)
	if !ok || got.ETag != "" || got.HasRemote {
		t.Fatalf("mergeIf with false cond unexpectedly mutated cache: %+v", got)
	}

	cache.mergeIf(objectRecord{
		Key:         key,
		Size:        250,
		ChunkSize:   MinChunkSize,
		ETag:        "etag-1",
		HasRemote:   true,
		Active:      false,
		Bitmap:      bm250,
		CachedBytes: 250,
	}, func() bool { return true })
	got, ok = cache.get(key)
	if !ok || got.Active || got.SHA256 != "finalized-sha" || got.ETag != "etag-1" || !got.HasRemote {
		t.Fatalf("mergeIf finalized enrichment = %+v", got)
	}
}

func TestResolvePutOptions(t *testing.T) {
	if po := resolvePutOptions(nil); po.newObject {
		t.Fatalf("resolvePutOptions(nil) = %+v, want newObject=false", po)
	}
	if po := resolvePutOptions([]PutOption{nil, nil}); po.newObject {
		t.Fatalf("resolvePutOptions(nils) = %+v, want newObject=false", po)
	}
	if po := resolvePutOptions([]PutOption{nil, WithNewObject(), nil}); !po.newObject {
		t.Fatalf("resolvePutOptions(WithNewObject) = %+v, want newObject=true", po)
	}
}

func TestAppendAndConcurrentReadUnderCacheEviction(t *testing.T) {
	st, err := Open(Options{
		DataDir:       t.TempDir(),
		ChunkSize:     MinChunkSize,
		MaxObjectSize: 256 << 10,
		SyncOnWrite:   BoolPtr(false),
	})
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	defer st.Close()

	ls := st.(*localStore)
	ctx := context.Background()

	const chunks = 48
	const chunkSize = 2048
	expected := make([]byte, chunks*chunkSize)
	for i := range expected {
		expected[i] = byte((i*17 + i/131 + 5) & 0xff)
	}

	firstExt, err := st.Put(ctx, bytes.NewReader(expected[:chunkSize]))
	if err != nil {
		t.Fatalf("Put(0) error = %v", err)
	}
	if len(firstExt) != 1 || firstExt[0].Offset != 0 || firstExt[0].Length != chunkSize {
		t.Fatalf("Put(0) = %+v, want single extent [0,%d)", firstExt, chunkSize)
	}
	key := firstExt[0].Key

	done := make(chan struct{})
	var (
		wg       sync.WaitGroup
		errMu    sync.Mutex
		firstErr error
	)
	recordErr := func(e error) {
		errMu.Lock()
		if firstErr == nil {
			firstErr = e
		}
		errMu.Unlock()
	}

	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-done:
				return
			default:
				ls.cache.clear()
				time.Sleep(time.Millisecond)
			}
		}
	}()

	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			buf := make([]byte, 4096)
			for {
				select {
				case <-done:
					return
				default:
					meta, err := st.Stat(ctx, key)
					if err != nil {
						recordErr(err)
						return
					}
					if meta.Size == 0 {
						continue
					}
					off := max(int64(0), meta.Size-int64(len(buf)))
					n, err := st.ReadAt(ctx, key, buf, off)
					if err != nil && !errors.Is(err, io.EOF) {
						recordErr(err)
						return
					}
					if n > 0 && !bytes.Equal(buf[:n], expected[off:off+int64(n)]) {
						recordErr(errors.New("mismatched bytes during cache eviction"))
						return
					}
				}
			}
		}()
	}

	wantOff := int64(chunkSize)
	for i := 1; i < chunks; i++ {
		part := expected[i*chunkSize : (i+1)*chunkSize]
		exts, err := st.Put(ctx, bytes.NewReader(part))
		if err != nil {
			close(done)
			wg.Wait()
			t.Fatalf("Put(%d) error = %v", i, err)
		}
		if len(exts) != 1 || exts[0].Key != key || exts[0].Offset != wantOff || exts[0].Length != int64(len(part)) {
			close(done)
			wg.Wait()
			t.Fatalf("Put(%d) = %+v, want key=%q off=%d len=%d", i, exts, key, wantOff, len(part))
		}
		wantOff += int64(len(part))
	}

	close(done)
	wg.Wait()

	if firstErr != nil {
		t.Fatalf("concurrent reader failed: %v", firstErr)
	}

	if exts, err := st.Put(ctx, bytes.NewReader(nil), WithNewObject()); err != nil || len(exts) != 0 {
		t.Fatalf("Put(0, WithNewObject) = (%+v, %v), want (nil, nil)", exts, err)
	}

	meta, err := st.Stat(ctx, key)
	if err != nil {
		t.Fatalf("Stat() error = %v", err)
	}
	wantSHA := testSHA256Hex(expected)
	if meta.Size != int64(len(expected)) || meta.SHA256 != wantSHA || meta.CacheState != CacheFull || meta.LocalCachedBytes != int64(len(expected)) {
		t.Fatalf("Stat() = %+v, want size=%d sha=%s FULL", meta, len(expected), wantSHA)
	}
}
