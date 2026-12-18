package layercache_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/starsrc/bowl/internal/layer"
	"github.com/starsrc/bowl/internal/layercache"
	"github.com/starsrc/bowl/internal/layercache/ext4meta"
	"github.com/starsrc/bowl/internal/objectstore"
	"github.com/starsrc/bowl/internal/objectstore/pgtest"
	"github.com/starsrc/bowl/internal/task"
)

type testEnv struct {
	pool    *pgxpool.Pool
	objects objectstore.Store
	layers  layer.Store
	cache   layercache.Store
	tasks   task.Store
}

func setupTestEnv(t *testing.T) *testEnv {
	t.Helper()
	ctx := context.Background()
	pool := pgtest.OpenPool(t)
	objects, err := objectstore.New(ctx, objectstore.Options{
		DB:      pool,
		DataDir: filepath.Join(t.TempDir(), "objects"),
	})
	if err != nil {
		t.Fatalf("objectstore.New: %v", err)
	}
	t.Cleanup(func() {
		if closer, ok := objects.(interface{ Close() error }); ok {
			_ = closer.Close()
		}
	})
	layers, err := layer.New(ctx, layer.Options{
		DB:      pool,
		Objects: objects,
	})
	if err != nil {
		t.Fatalf("layer.New: %v", err)
	}
	cache, err := layercache.New(ctx, layercache.Options{
		DB:                  pool,
		Layers:              layers,
		Objects:             objects,
		DefaultExt4DiskSize: 128 << 20,
	})
	if err != nil {
		t.Fatalf("layercache.New: %v", err)
	}
	tasks, err := task.New(ctx, task.Options{DB: pool})
	if err != nil {
		t.Fatalf("task.New: %v", err)
	}
	return &testEnv{
		pool:    pool,
		objects: objects,
		layers:  layers,
		cache:   cache,
		tasks:   tasks,
	}
}

func createBaseLayer(t *testing.T, env *testEnv) layer.LayerID {
	t.Helper()
	ctx := context.Background()
	lm, err := env.layers.Create(ctx)
	if err != nil {
		t.Fatalf("Create layer: %v", err)
	}
	dir, err := env.layers.Mkdir(ctx, lm.ID, layer.RootIno, "etc", layer.CreateMeta{Mode: 0o755})
	if err != nil {
		t.Fatalf("Mkdir etc: %v", err)
	}
	f1, err := env.layers.CreateFile(ctx, lm.ID, dir.Ino, "config.txt", layer.CreateMeta{Mode: 0o644})
	if err != nil {
		t.Fatalf("CreateFile config.txt: %v", err)
	}
	if _, err := env.layers.WriteAt(ctx, lm.ID, f1.Ino, []byte("hello-bowl-config"), 0); err != nil {
		t.Fatalf("WriteAt config.txt: %v", err)
	}
	if err := env.layers.SetXattr(ctx, lm.ID, f1.Ino, "user.role", []byte("cfg")); err != nil {
		t.Fatalf("SetXattr config.txt: %v", err)
	}
	if _, err := env.layers.Link(ctx, lm.ID, dir.Ino, "config-link.txt", f1.Ino); err != nil {
		t.Fatalf("Link config-link.txt: %v", err)
	}
	if _, err := env.layers.Symlink(ctx, lm.ID, layer.RootIno, "cfg.lnk", "etc/config.txt", layer.CreateMeta{Mode: 0o777}); err != nil {
		t.Fatalf("Symlink cfg.lnk: %v", err)
	}
	if _, err := env.layers.Mknod(ctx, lm.ID, layer.RootIno, "fifo0", layer.KindFIFO, layer.CreateMeta{Mode: 0o644}); err != nil {
		t.Fatalf("Mknod fifo0: %v", err)
	}
	if _, err := env.layers.Seal(ctx, lm.ID); err != nil {
		t.Fatalf("Seal base layer: %v", err)
	}
	return lm.ID
}

func countTableRows(t *testing.T, pool *pgxpool.Pool, table string) int64 {
	t.Helper()
	var n int64
	if err := pool.QueryRow(context.Background(), "SELECT COUNT(*) FROM "+table).Scan(&n); err != nil {
		t.Fatalf("count %s: %v", table, err)
	}
	return n
}

func TestBuildFullHitAndLoad(t *testing.T) {
	env := setupTestEnv(t)
	ctx := context.Background()

	if _, _, err := env.cache.Build(nil, layercache.BuildRequest{LayerID: "l1"}); !errors.Is(err, layercache.ErrNilContext) {
		t.Fatalf("Build(nil ctx) = %v, want ErrNilContext", err)
	}
	if _, _, err := env.cache.Build(ctx, layercache.BuildRequest{LayerID: ""}); !errors.Is(err, layercache.ErrInvalidInput) {
		t.Fatalf("Build(empty layer) = %v, want ErrInvalidInput", err)
	}
	if _, _, err := env.cache.Build(ctx, layercache.BuildRequest{LayerID: "missing-layer"}); !errors.Is(err, layer.ErrNotFound) {
		t.Fatalf("Build(missing) = %v, want layer.ErrNotFound", err)
	}

	unsealed, err := env.layers.Create(ctx)
	if err != nil {
		t.Fatalf("Create unsealed: %v", err)
	}
	if _, _, err := env.cache.Build(ctx, layercache.BuildRequest{LayerID: unsealed.ID}); !errors.Is(err, layer.ErrNotSealed) {
		t.Fatalf("Build(unsealed) = %v, want layer.ErrNotSealed", err)
	}

	baseID := createBaseLayer(t, env)
	entry, stats, err := env.cache.Build(ctx, layercache.BuildRequest{LayerID: baseID})
	if err != nil {
		t.Fatalf("Build(base): %v", err)
	}
	if stats.Mode != layercache.BuildModeFull {
		t.Fatalf("stats.Mode = %q, want %q", stats.Mode, layercache.BuildModeFull)
	}
	if entry.LayerID != baseID || entry.Ext4DiskSizeBytes != 128<<20 || entry.InodeCount == 0 {
		t.Fatalf("unexpected entry: %+v", entry)
	}

	gotEntry, err := env.cache.Get(ctx, baseID)
	if err != nil {
		t.Fatalf("Get(base): %v", err)
	}
	if gotEntry.LayerID != entry.LayerID || gotEntry.RawMetaBytes != entry.RawMetaBytes {
		t.Fatalf("Get mismatch: got %+v, want %+v", gotEntry, entry)
	}

	hitEntry, hitStats, err := env.cache.Build(ctx, layercache.BuildRequest{LayerID: baseID})
	if err != nil {
		t.Fatalf("Build(hit): %v", err)
	}
	if hitStats.Mode != layercache.BuildModeHit || !reflect.DeepEqual(hitEntry.RawMetaExtents, entry.RawMetaExtents) {
		t.Fatalf("expected hit returning same extents, got mode=%q", hitStats.Mode)
	}

	wantTree, err := env.layers.ExportTree(ctx, baseID)
	if err != nil {
		t.Fatalf("ExportTree: %v", err)
	}
	gotTree, err := env.cache.LoadRawTree(ctx, baseID)
	if err != nil {
		t.Fatalf("LoadRawTree: %v", err)
	}
	if !reflect.DeepEqual(gotTree, wantTree) {
		t.Fatalf("LoadRawTree != ExportTree")
	}

	bundle, err := env.cache.LoadExt4Meta(ctx, baseID)
	if err != nil {
		t.Fatalf("LoadExt4Meta: %v", err)
	}
	if bundle.DiskSizeBytes != 128<<20 || len(bundle.DataRuns) == 0 {
		t.Fatalf("unexpected bundle: disk=%d runs=%d", bundle.DiskSizeBytes, len(bundle.DataRuns))
	}

	buf := make([]byte, bundle.DataRuns[0].ValidBytes)
	n, err := env.layers.ReadExtent(ctx, bundle.DataRuns[0].Extent, buf, 0)
	if err != nil || n != len(buf) || !bytes.Equal(buf, []byte("hello-bowl-config")) {
		t.Fatalf("ReadExtent via DataRun = (%d, %q, %v)", n, string(buf), err)
	}

	if fsckBin, err := exec.LookPath("fsck.ext4"); err == nil {
		imgPath := filepath.Join(t.TempDir(), "cached.ext4")
		f, err := os.Create(imgPath)
		if err != nil {
			t.Fatalf("create img: %v", err)
		}
		if err := f.Truncate(bundle.DiskSizeBytes); err != nil {
			_ = f.Close()
			t.Fatalf("truncate: %v", err)
		}
		for _, mb := range bundle.MetaBlocks {
			if _, err := f.WriteAt(mb.Data, int64(mb.LBA)*ext4meta.BlockSize); err != nil {
				_ = f.Close()
				t.Fatalf("write meta: %v", err)
			}
		}
		_ = f.Close()
		if out, err := exec.Command(fsckBin, "-fn", imgPath).CombinedOutput(); err != nil {
			t.Fatalf("fsck.ext4 failed (%v):\n%s", err, string(out))
		}
	}
}

func TestBuildSameTreeFullSharePartialShareAndDeleteGC(t *testing.T) {
	env := setupTestEnv(t)
	ctx := context.Background()

	layerA := createBaseLayer(t, env)
	entryA, statsA, err := env.cache.Build(ctx, layercache.BuildRequest{
		LayerID:       layerA,
		DiskSizeBytes: 128 << 20,
	})
	if err != nil || statsA.Mode != layercache.BuildModeFull {
		t.Fatalf("Build(A) = (%+v, %v)", statsA, err)
	}

	cloneB, err := env.layers.Clone(ctx, layerA)
	if err != nil {
		t.Fatalf("Clone A->B: %v", err)
	}
	if _, err := env.layers.Seal(ctx, cloneB.ID); err != nil {
		t.Fatalf("Seal B: %v", err)
	}

	entryB, statsB, err := env.cache.Build(ctx, layercache.BuildRequest{
		LayerID:       cloneB.ID,
		ParentLayerID: layerA,
		DiskSizeBytes: 128 << 20,
	})
	if err != nil {
		t.Fatalf("Build(B): %v", err)
	}
	if statsB.Mode != layercache.BuildModeShared {
		t.Fatalf("Build(B) mode = %q, want %q", statsB.Mode, layercache.BuildModeShared)
	}
	if !reflect.DeepEqual(entryB.RawMetaExtents, entryA.RawMetaExtents) || !reflect.DeepEqual(entryB.Ext4MetaExtents, entryA.Ext4MetaExtents) {
		t.Fatalf("expected B to share both raw and ext4 extents with A")
	}

	if err := env.cache.Delete(ctx, layerA); err != nil {
		t.Fatalf("Delete(A): %v", err)
	}
	if _, err := env.cache.Get(ctx, layerA); !errors.Is(err, layercache.ErrNotFound) {
		t.Fatalf("Get(A) after delete = %v, want ErrNotFound", err)
	}
	if _, err := env.cache.LoadRawTree(ctx, cloneB.ID); err != nil {
		t.Fatalf("LoadRawTree(B) after Delete(A) failed: %v", err)
	}
	if _, err := env.cache.LoadExt4Meta(ctx, cloneB.ID); err != nil {
		t.Fatalf("LoadExt4Meta(B) after Delete(A) failed: %v", err)
	}

	cloneC, err := env.layers.Clone(ctx, cloneB.ID)
	if err != nil {
		t.Fatalf("Clone B->C: %v", err)
	}
	if _, err := env.layers.Seal(ctx, cloneC.ID); err != nil {
		t.Fatalf("Seal C: %v", err)
	}
	entryC, statsC, err := env.cache.Build(ctx, layercache.BuildRequest{
		LayerID:       cloneC.ID,
		ParentLayerID: cloneB.ID,
		DiskSizeBytes: 256 << 20,
	})
	if err != nil {
		t.Fatalf("Build(C): %v", err)
	}
	if statsC.Mode != layercache.BuildModeSharedRaw {
		t.Fatalf("Build(C) mode = %q, want %q", statsC.Mode, layercache.BuildModeSharedRaw)
	}
	if !reflect.DeepEqual(entryC.RawMetaExtents, entryB.RawMetaExtents) {
		t.Fatalf("expected C to share raw extents with B")
	}
	if reflect.DeepEqual(entryC.Ext4MetaExtents, entryB.Ext4MetaExtents) {
		t.Fatalf("expected C to create new ext4 extents for 256MiB")
	}
	if entryC.Ext4DiskSizeBytes != 256<<20 {
		t.Fatalf("entryC.Ext4DiskSizeBytes = %d, want %d", entryC.Ext4DiskSizeBytes, 256<<20)
	}

	if err := env.cache.Delete(ctx, cloneB.ID); err != nil {
		t.Fatalf("Delete(B): %v", err)
	}
	if _, err := env.objects.Stat(ctx, entryB.Ext4MetaExtents[0].Key); !errors.Is(err, objectstore.ErrNotFound) {
		t.Fatalf("expected B's unshared ext4 object to be deleted, stat err = %v", err)
	}
	if _, err := env.cache.LoadRawTree(ctx, cloneC.ID); err != nil {
		t.Fatalf("LoadRawTree(C) after Delete(B) failed: %v", err)
	}

	if err := env.cache.Delete(ctx, cloneC.ID); err != nil {
		t.Fatalf("Delete(C): %v", err)
	}
	if err := env.cache.Delete(ctx, cloneC.ID); err != nil {
		t.Fatalf("idempotent Delete(C): %v", err)
	}
	if _, err := env.objects.Stat(ctx, entryC.RawMetaExtents[0].Key); !errors.Is(err, objectstore.ErrNotFound) {
		t.Fatalf("expected shared raw object to be deleted, stat err = %v", err)
	}
	if _, err := env.objects.Stat(ctx, entryC.Ext4MetaExtents[0].Key); !errors.Is(err, objectstore.ErrNotFound) {
		t.Fatalf("expected C ext4 object to be deleted, stat err = %v", err)
	}
	if refs := countTableRows(t, env.pool, "layercache.object_refs"); refs != 0 {
		t.Fatalf("leaked layercache.object_refs rows: %d", refs)
	}
	if pending := countTableRows(t, env.pool, "layercache.pending_object_deletes"); pending != 0 {
		t.Fatalf("leaked layercache.pending_object_deletes rows: %d", pending)
	}
}

func TestBuildIncrementalDeltaAndParentObjectMissingFallback(t *testing.T) {
	env := setupTestEnv(t)
	ctx := context.Background()

	layerA := createBaseLayer(t, env)
	entryA, _, err := env.cache.Build(ctx, layercache.BuildRequest{LayerID: layerA})
	if err != nil {
		t.Fatalf("Build(A): %v", err)
	}

	cloneB, err := env.layers.Clone(ctx, layerA)
	if err != nil {
		t.Fatalf("Clone A->B: %v", err)
	}
	etcAttr, err := env.layers.Lookup(ctx, cloneB.ID, layer.RootIno, "etc")
	if err != nil {
		t.Fatalf("Lookup etc: %v", err)
	}
	cfgAttr, err := env.layers.Lookup(ctx, cloneB.ID, etcAttr.Ino, "config.txt")
	if err != nil {
		t.Fatalf("Lookup config.txt: %v", err)
	}
	if _, err := env.layers.WriteAt(ctx, cloneB.ID, cfgAttr.Ino, []byte("updated-in-B-content"), 0); err != nil {
		t.Fatalf("WriteAt B: %v", err)
	}
	if err := env.layers.SetXattr(ctx, cloneB.ID, cfgAttr.Ino, "user.ver", []byte("2")); err != nil {
		t.Fatalf("SetXattr B: %v", err)
	}
	if err := env.layers.Unlink(ctx, cloneB.ID, layer.RootIno, "fifo0"); err != nil {
		t.Fatalf("Unlink fifo0: %v", err)
	}
	newDir, err := env.layers.Mkdir(ctx, cloneB.ID, layer.RootIno, "var", layer.CreateMeta{Mode: 0o755})
	if err != nil {
		t.Fatalf("Mkdir var: %v", err)
	}
	logFile, err := env.layers.CreateFile(ctx, cloneB.ID, newDir.Ino, "app.log", layer.CreateMeta{Mode: 0o600})
	if err != nil {
		t.Fatalf("CreateFile app.log: %v", err)
	}
	if _, err := env.layers.WriteAt(ctx, cloneB.ID, logFile.Ino, []byte("log-line-1\n"), 0); err != nil {
		t.Fatalf("WriteAt app.log: %v", err)
	}
	if _, err := env.layers.Seal(ctx, cloneB.ID); err != nil {
		t.Fatalf("Seal B: %v", err)
	}

	_, statsB, err := env.cache.Build(ctx, layercache.BuildRequest{
		LayerID:       cloneB.ID,
		ParentLayerID: layerA,
	})
	if err != nil {
		t.Fatalf("Build(B incremental): %v", err)
	}
	if statsB.Mode != layercache.BuildModeIncremental {
		t.Fatalf("Build(B) mode = %q, want %q", statsB.Mode, layercache.BuildModeIncremental)
	}

	wantB, err := env.layers.ExportTree(ctx, cloneB.ID)
	if err != nil {
		t.Fatalf("ExportTree(B): %v", err)
	}
	gotB, err := env.cache.LoadRawTree(ctx, cloneB.ID)
	if err != nil {
		t.Fatalf("LoadRawTree(B): %v", err)
	}
	if !reflect.DeepEqual(gotB, wantB) {
		t.Fatalf("incremental LoadRawTree(B) != ExportTree(B)")
	}
	bundleB, err := env.cache.LoadExt4Meta(ctx, cloneB.ID)
	if err != nil {
		t.Fatalf("LoadExt4Meta(B): %v", err)
	}
	if bundleB.BaseManifest.ByPath()["/var/app.log"] == nil || bundleB.BaseManifest.ByPath()["/fifo0"] != nil {
		t.Fatalf("unexpected BaseManifest paths after incremental build")
	}

	if err := env.objects.Delete(ctx, entryA.RawMetaExtents[0].Key); err != nil {
		t.Fatalf("delete parent raw object to simulate concurrent GC: %v", err)
	}
	cloneC, err := env.layers.Clone(ctx, layerA)
	if err != nil {
		t.Fatalf("Clone A->C: %v", err)
	}
	if _, err := env.layers.CreateFile(ctx, cloneC.ID, layer.RootIno, "fallback.txt", layer.CreateMeta{Mode: 0o644}); err != nil {
		t.Fatalf("CreateFile fallback.txt: %v", err)
	}
	if _, err := env.layers.Seal(ctx, cloneC.ID); err != nil {
		t.Fatalf("Seal C: %v", err)
	}
	_, statsC, err := env.cache.Build(ctx, layercache.BuildRequest{
		LayerID:       cloneC.ID,
		ParentLayerID: layerA,
	})
	if err != nil {
		t.Fatalf("Build(C fallback): %v", err)
	}
	if statsC.Mode != layercache.BuildModeFull {
		t.Fatalf("Build(C) mode = %q, want %q", statsC.Mode, layercache.BuildModeFull)
	}
}

func TestConcurrentDeleteParentAndBuildChildNoUAF(t *testing.T) {
	env := setupTestEnv(t)
	ctx := context.Background()

	for iter := range 12 {
		parentID := createBaseLayer(t, env)
		if _, _, err := env.cache.Build(ctx, layercache.BuildRequest{
			LayerID:       parentID,
			DiskSizeBytes: 128 << 20,
		}); err != nil {
			t.Fatalf("iter %d Build(parent): %v", iter, err)
		}

		childMeta, err := env.layers.Clone(ctx, parentID)
		if err != nil {
			t.Fatalf("iter %d Clone: %v", iter, err)
		}
		if iter%2 == 1 {
			if _, err := env.layers.CreateFile(ctx, childMeta.ID, layer.RootIno, fmt.Sprintf("f_%d", iter), layer.CreateMeta{Mode: 0o644}); err != nil {
				t.Fatalf("iter %d CreateFile: %v", iter, err)
			}
		}
		if _, err := env.layers.Seal(ctx, childMeta.ID); err != nil {
			t.Fatalf("iter %d Seal child: %v", iter, err)
		}

		start := make(chan struct{})
		var wg sync.WaitGroup
		var delErr, buildErr error
		wg.Add(2)
		go func() {
			defer wg.Done()
			<-start
			delErr = env.cache.Delete(ctx, parentID)
		}()
		go func() {
			defer wg.Done()
			<-start
			_, _, buildErr = env.cache.Build(ctx, layercache.BuildRequest{
				LayerID:       childMeta.ID,
				ParentLayerID: parentID,
				DiskSizeBytes: 128 << 20,
			})
		}()
		close(start)
		wg.Wait()

		if delErr != nil {
			t.Fatalf("iter %d Delete(parent) failed: %v", iter, delErr)
		}
		if buildErr != nil {
			t.Fatalf("iter %d Build(child) failed: %v", iter, buildErr)
		}

		if _, err := env.cache.LoadRawTree(ctx, childMeta.ID); err != nil {
			t.Fatalf("iter %d UAF on child LoadRawTree: %v", iter, err)
		}
		if _, err := env.cache.LoadExt4Meta(ctx, childMeta.ID); err != nil {
			t.Fatalf("iter %d UAF on child LoadExt4Meta: %v", iter, err)
		}
		if err := env.cache.Delete(ctx, childMeta.ID); err != nil {
			t.Fatalf("iter %d Delete(child): %v", iter, err)
		}
	}

	if refs := countTableRows(t, env.pool, "layercache.object_refs"); refs != 0 {
		t.Fatalf("leaked object_refs after concurrent race test: %d", refs)
	}
	if pending := countTableRows(t, env.pool, "layercache.pending_object_deletes"); pending != 0 {
		t.Fatalf("leaked pending_object_deletes after concurrent race test: %d", pending)
	}
}

func TestConcurrentSingleflightSameLayer(t *testing.T) {
	env := setupTestEnv(t)
	ctx := context.Background()
	layerID := createBaseLayer(t, env)

	const workers = 8
	start := make(chan struct{})
	entries := make([]layercache.Entry, workers)
	errs := make([]error, workers)
	var wg sync.WaitGroup
	for i := range workers {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-start
			e, _, err := env.cache.Build(ctx, layercache.BuildRequest{LayerID: layerID})
			entries[idx] = e
			errs[idx] = err
		}(i)
	}
	close(start)
	wg.Wait()

	for i := range workers {
		if errs[i] != nil {
			t.Fatalf("worker %d Build failed: %v", i, errs[i])
		}
		if !reflect.DeepEqual(entries[i].RawMetaExtents, entries[0].RawMetaExtents) {
			t.Fatalf("worker %d got divergent raw extents", i)
		}
	}
	if err := env.cache.Delete(ctx, layerID); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	if refs := countTableRows(t, env.pool, "layercache.object_refs"); refs != 0 {
		t.Fatalf("leaked object_refs: %d", refs)
	}
}

type mockCommitUpdater struct {
	mu              sync.Mutex
	readyCalls      map[string]int
	failedCalls     map[string]string
	failReadyBudget atomic.Int32
	permanentFail   atomic.Bool
}

func newMockCommitUpdater() *mockCommitUpdater {
	return &mockCommitUpdater{
		readyCalls:  make(map[string]int),
		failedCalls: make(map[string]string),
	}
}

func (m *mockCommitUpdater) MarkCommitReady(_ context.Context, volID, commitID string) error {
	if m.permanentFail.Load() {
		return errors.New("db unavailable")
	}
	if m.failReadyBudget.Add(-1) >= 0 {
		return errors.New("transient mark ready error")
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.readyCalls[volID+":"+commitID]++
	return nil
}

func (m *mockCommitUpdater) MarkCommitFailed(_ context.Context, volID, commitID, reason string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.failedCalls[volID+":"+commitID] = reason
	return nil
}

func waitForTaskTerminal(t *testing.T, ts task.Store, id task.TaskID) task.Task {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		got, err := ts.Get(context.Background(), id)
		if err != nil {
			t.Fatalf("task.Get(%s): %v", id, err)
		}
		if got.Status == task.StatusSuccess || got.Status == task.StatusFailed {
			return got
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for task %s", id)
	return task.Task{}
}

func TestWorkerTaskRunnerIntegration(t *testing.T) {
	env := setupTestEnv(t)
	ctx := context.Background()

	commits := newMockCommitUpdater()
	runner, err := task.NewRunner(task.RunnerOptions{
		DB:           env.pool,
		WorkerID:     "lc-worker-1",
		Concurrency:  2,
		PollInterval: 20 * time.Millisecond,
		BaseBackoff:  10 * time.Millisecond,
		MaxBackoff:   50 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("task.NewRunner: %v", err)
	}
	if err := layercache.RegisterTaskHandlers(runner, env.cache, commits); err != nil {
		t.Fatalf("RegisterTaskHandlers: %v", err)
	}
	if err := runner.Start(ctx); err != nil {
		t.Fatalf("runner.Start: %v", err)
	}
	defer func() {
		stopCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = runner.Stop(stopCtx)
	}()

	layerA := createBaseLayer(t, env)
	commits.failReadyBudget.Store(1)

	payload1, _ := json.Marshal(layercache.BuildTaskPayload{
		VolumeID:      "vol-1",
		CommitID:      "commit-1",
		LayerID:       layerA,
		DiskSizeBytes: 128 << 20,
	})
	t1, err := env.tasks.Enqueue(ctx, task.EnqueueRequest{
		Module:      layercache.TaskModule,
		Kind:        layercache.TaskKindBuild,
		Payload:     payload1,
		MaxAttempts: 3,
	})
	if err != nil {
		t.Fatalf("Enqueue t1: %v", err)
	}
	done1 := waitForTaskTerminal(t, env.tasks, t1.ID)
	if done1.Status != task.StatusSuccess || done1.Attempt != 2 {
		t.Fatalf("t1 = (status=%s attempt=%d err=%s), want (success, 2)", done1.Status, done1.Attempt, done1.LastError)
	}
	var res1 layercache.BuildTaskResult
	if err := json.Unmarshal(done1.Result, &res1); err != nil || res1.LayerID != layerA || res1.Mode != layercache.BuildModeHit {
		t.Fatalf("unexpected t1 result: %s (%v)", string(done1.Result), err)
	}
	commits.mu.Lock()
	readyCount := commits.readyCalls["vol-1:commit-1"]
	commits.mu.Unlock()
	if readyCount != 1 {
		t.Fatalf("MarkCommitReady count = %d, want 1", readyCount)
	}

	payloadMissing, _ := json.Marshal(layercache.BuildTaskPayload{
		VolumeID:      "vol-1",
		CommitID:      "commit-deleted",
		LayerID:       "nonexistent-layer-id",
		DiskSizeBytes: 128 << 20,
	})
	t2, err := env.tasks.Enqueue(ctx, task.EnqueueRequest{
		Module:      layercache.TaskModule,
		Kind:        layercache.TaskKindBuild,
		Payload:     payloadMissing,
		MaxAttempts: 3,
	})
	if err != nil {
		t.Fatalf("Enqueue t2: %v", err)
	}
	done2 := waitForTaskTerminal(t, env.tasks, t2.ID)
	if done2.Status != task.StatusSuccess {
		t.Fatalf("t2 status = %s, want success (skipped)", done2.Status)
	}
	var res2 layercache.BuildTaskResult
	if err := json.Unmarshal(done2.Result, &res2); err != nil || !res2.Skipped || res2.Reason != "layer_deleted" {
		t.Fatalf("unexpected t2 result: %s", string(done2.Result))
	}

	unsealed, err := env.layers.Create(ctx)
	if err != nil {
		t.Fatalf("Create unsealed: %v", err)
	}
	payloadFail, _ := json.Marshal(layercache.BuildTaskPayload{
		VolumeID:      "vol-1",
		CommitID:      "commit-bad",
		LayerID:       unsealed.ID,
		DiskSizeBytes: 128 << 20,
	})
	t3, err := env.tasks.Enqueue(ctx, task.EnqueueRequest{
		Module:      layercache.TaskModule,
		Kind:        layercache.TaskKindBuild,
		Payload:     payloadFail,
		MaxAttempts: 3,
	})
	if err != nil {
		t.Fatalf("Enqueue t3: %v", err)
	}
	done3 := waitForTaskTerminal(t, env.tasks, t3.ID)
	if done3.Status != task.StatusFailed || done3.Attempt != 1 {
		t.Fatalf("t3 = (status=%s attempt=%d), want (failed, 1)", done3.Status, done3.Attempt)
	}
	commits.mu.Lock()
	failReason := commits.failedCalls["vol-1:commit-bad"]
	commits.mu.Unlock()
	if failReason == "" {
		t.Fatalf("expected MarkCommitFailed to be called for commit-bad")
	}
}
