package volume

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
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/starsrc/bowl/internal/layer"
	"github.com/starsrc/bowl/internal/objectstore"
	"github.com/starsrc/bowl/internal/objectstore/pgtest"
	"github.com/starsrc/bowl/internal/task"
	"github.com/starsrc/bowl/internal/volume/ext4meta"
)

type lcTestEnv struct {
	pool    *pgxpool.Pool
	objects objectstore.Store
	layers  layer.Store
	tasks   task.Store
	store   *pgStore
}

func setupLCTestEnv(t *testing.T) *lcTestEnv {
	t.Helper()
	ctx := context.Background()
	pool := pgtest.OpenPool(t)
	objects, err := objectstore.New(ctx, objectstore.Options{
		DataDir: filepath.Join(t.TempDir(), "objects"),
	})
	if err != nil {
		t.Fatalf("objectstore.New: %v", err)
	}
	layers, err := layer.New(ctx, layer.Options{
		DB:      pool,
		Objects: objects,
	})
	if err != nil {
		t.Fatalf("layer.New: %v", err)
	}
	tasks, err := task.New(ctx, task.Options{DB: pool})
	if err != nil {
		t.Fatalf("task.New: %v", err)
	}
	rawStore, err := New(ctx, Options{
		DB:                    pool,
		Layers:                layers,
		Objects:               objects,
		Tasks:                 tasks,
		DefaultVolumeMaxBytes: 128 << 20,
	})
	if err != nil {
		t.Fatalf("volume.New: %v", err)
	}
	t.Cleanup(func() {
		_ = rawStore.Close()
	})
	return &lcTestEnv{
		pool:    pool,
		objects: objects,
		layers:  layers,
		tasks:   tasks,
		store:   rawStore.(*pgStore),
	}
}

func lcCreateBaseLayer(t *testing.T, env *lcTestEnv) layer.LayerID {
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

func lcCountTableRows(t *testing.T, pool *pgxpool.Pool, table string) int64 {
	t.Helper()
	var n int64
	if err := pool.QueryRow(context.Background(), "SELECT COUNT(*) FROM "+table).Scan(&n); err != nil {
		t.Fatalf("count %s: %v", table, err)
	}
	return n
}

func lcWaitForTaskTerminal(t *testing.T, ts task.Store, id task.TaskID) task.Task {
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

func TestLayerCacheBuildFullHitAndLoad(t *testing.T) {
	env := setupLCTestEnv(t)
	ctx := context.Background()

	if _, _, err := env.store.buildLayerCache(nil, layerCacheBuildRequest{LayerID: "l1"}); !errors.Is(err, ErrNilContext) {
		t.Fatalf("buildLayerCache(nil ctx) = %v, want ErrNilContext", err)
	}
	if _, _, err := env.store.buildLayerCache(ctx, layerCacheBuildRequest{LayerID: ""}); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("buildLayerCache(empty layer) = %v, want ErrInvalidInput", err)
	}
	if _, _, err := env.store.buildLayerCache(ctx, layerCacheBuildRequest{LayerID: "missing-layer"}); !errors.Is(err, layer.ErrNotFound) {
		t.Fatalf("buildLayerCache(missing) = %v, want layer.ErrNotFound", err)
	}

	unsealed, err := env.layers.Create(ctx)
	if err != nil {
		t.Fatalf("Create unsealed: %v", err)
	}
	if _, _, err := env.store.buildLayerCache(ctx, layerCacheBuildRequest{LayerID: unsealed.ID}); !errors.Is(err, layer.ErrNotSealed) {
		t.Fatalf("buildLayerCache(unsealed) = %v, want layer.ErrNotSealed", err)
	}

	baseID := lcCreateBaseLayer(t, env)
	entry, stats, err := env.store.buildLayerCache(ctx, layerCacheBuildRequest{LayerID: baseID})
	if err != nil {
		t.Fatalf("buildLayerCache(base): %v", err)
	}
	if stats.Mode != layerCacheBuildModeFull {
		t.Fatalf("stats.Mode = %q, want %q", stats.Mode, layerCacheBuildModeFull)
	}
	if entry.LayerID != baseID || entry.Ext4DiskSizeBytes != 128<<20 || entry.InodeCount == 0 {
		t.Fatalf("unexpected entry: %+v", entry)
	}

	gotEntry, err := env.store.getLayerCache(ctx, baseID)
	if err != nil {
		t.Fatalf("getLayerCache(base): %v", err)
	}
	if gotEntry.LayerID != entry.LayerID || gotEntry.RawMetaBytes != entry.RawMetaBytes {
		t.Fatalf("getLayerCache mismatch: got %+v, want %+v", gotEntry, entry)
	}

	hitEntry, hitStats, err := env.store.buildLayerCache(ctx, layerCacheBuildRequest{LayerID: baseID})
	if err != nil {
		t.Fatalf("buildLayerCache(hit): %v", err)
	}
	if hitStats.Mode != layerCacheBuildModeHit || !reflect.DeepEqual(hitEntry.RawMetaExtents, entry.RawMetaExtents) {
		t.Fatalf("expected hit returning same extents, got mode=%q", hitStats.Mode)
	}

	wantTree, err := env.layers.ExportTree(ctx, baseID)
	if err != nil {
		t.Fatalf("ExportTree: %v", err)
	}
	gotTree, err := env.store.LoadRawTree(ctx, baseID)
	if err != nil {
		t.Fatalf("LoadRawTree: %v", err)
	}
	if !reflect.DeepEqual(gotTree, wantTree) {
		t.Fatalf("LoadRawTree != ExportTree")
	}

	bundle, err := env.store.loadExt4Meta(ctx, baseID)
	if err != nil {
		t.Fatalf("loadExt4Meta: %v", err)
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

func TestLayerCacheBuildSameTreeFullSharePartialShareAndDeleteGC(t *testing.T) {
	env := setupLCTestEnv(t)
	ctx := context.Background()

	layerA := lcCreateBaseLayer(t, env)
	entryA, statsA, err := env.store.buildLayerCache(ctx, layerCacheBuildRequest{
		LayerID:       layerA,
		DiskSizeBytes: 128 << 20,
	})
	if err != nil || statsA.Mode != layerCacheBuildModeFull {
		t.Fatalf("buildLayerCache(A) = (%+v, %v)", statsA, err)
	}

	cloneB, err := env.layers.Clone(ctx, layerA)
	if err != nil {
		t.Fatalf("Clone A->B: %v", err)
	}
	if _, err := env.layers.Seal(ctx, cloneB.ID); err != nil {
		t.Fatalf("Seal B: %v", err)
	}

	entryB, statsB, err := env.store.buildLayerCache(ctx, layerCacheBuildRequest{
		LayerID:       cloneB.ID,
		ParentLayerID: layerA,
		DiskSizeBytes: 128 << 20,
	})
	if err != nil {
		t.Fatalf("buildLayerCache(B): %v", err)
	}
	if statsB.Mode != layerCacheBuildModeShared {
		t.Fatalf("buildLayerCache(B) mode = %q, want %q", statsB.Mode, layerCacheBuildModeShared)
	}
	if !reflect.DeepEqual(entryB.RawMetaExtents, entryA.RawMetaExtents) || !reflect.DeepEqual(entryB.Ext4MetaExtents, entryA.Ext4MetaExtents) {
		t.Fatalf("expected B to share both raw and ext4 extents with A")
	}

	if err := env.store.deleteLayerCache(ctx, layerA); err != nil {
		t.Fatalf("deleteLayerCache(A): %v", err)
	}
	if _, err := env.store.getLayerCache(ctx, layerA); !errors.Is(err, ErrNotFound) {
		t.Fatalf("getLayerCache(A) after delete = %v, want ErrNotFound", err)
	}
	if _, err := env.store.LoadRawTree(ctx, cloneB.ID); err != nil {
		t.Fatalf("LoadRawTree(B) after deleteLayerCache(A) failed: %v", err)
	}
	if _, err := env.store.loadExt4Meta(ctx, cloneB.ID); err != nil {
		t.Fatalf("loadExt4Meta(B) after deleteLayerCache(A) failed: %v", err)
	}

	cloneC, err := env.layers.Clone(ctx, cloneB.ID)
	if err != nil {
		t.Fatalf("Clone B->C: %v", err)
	}
	if _, err := env.layers.Seal(ctx, cloneC.ID); err != nil {
		t.Fatalf("Seal C: %v", err)
	}
	entryC, statsC, err := env.store.buildLayerCache(ctx, layerCacheBuildRequest{
		LayerID:       cloneC.ID,
		ParentLayerID: cloneB.ID,
		DiskSizeBytes: 256 << 20,
	})
	if err != nil {
		t.Fatalf("buildLayerCache(C): %v", err)
	}
	if statsC.Mode != layerCacheBuildModeSharedRaw {
		t.Fatalf("buildLayerCache(C) mode = %q, want %q", statsC.Mode, layerCacheBuildModeSharedRaw)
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

	if err := env.store.deleteLayerCache(ctx, cloneB.ID); err != nil {
		t.Fatalf("deleteLayerCache(B): %v", err)
	}
	if _, err := env.objects.Stat(ctx, entryB.Ext4MetaExtents[0].Key); !errors.Is(err, objectstore.ErrNotFound) {
		t.Fatalf("expected B's unshared ext4 object to be deleted, stat err = %v", err)
	}
	if _, err := env.store.LoadRawTree(ctx, cloneC.ID); err != nil {
		t.Fatalf("LoadRawTree(C) after deleteLayerCache(B) failed: %v", err)
	}

	if err := env.store.deleteLayerCache(ctx, cloneC.ID); err != nil {
		t.Fatalf("deleteLayerCache(C): %v", err)
	}
	if err := env.store.deleteLayerCache(ctx, cloneC.ID); err != nil {
		t.Fatalf("idempotent deleteLayerCache(C): %v", err)
	}
	if _, err := env.objects.Stat(ctx, entryC.RawMetaExtents[0].Key); !errors.Is(err, objectstore.ErrNotFound) {
		t.Fatalf("expected shared raw object to be deleted, stat err = %v", err)
	}
	if _, err := env.objects.Stat(ctx, entryC.Ext4MetaExtents[0].Key); !errors.Is(err, objectstore.ErrNotFound) {
		t.Fatalf("expected C ext4 object to be deleted, stat err = %v", err)
	}
	if refs := lcCountTableRows(t, env.pool, "volume.layer_cache_object_refs"); refs != 0 {
		t.Fatalf("leaked volume.layer_cache_object_refs rows: %d", refs)
	}
	if pending := lcCountTableRows(t, env.pool, "volume.layer_cache_pending_object_deletes"); pending != 0 {
		t.Fatalf("leaked volume.layer_cache_pending_object_deletes rows: %d", pending)
	}
}

func TestLayerCacheBuildIncrementalDeltaAndParentObjectMissingFallback(t *testing.T) {
	env := setupLCTestEnv(t)
	ctx := context.Background()

	layerA := lcCreateBaseLayer(t, env)
	entryA, _, err := env.store.buildLayerCache(ctx, layerCacheBuildRequest{LayerID: layerA})
	if err != nil {
		t.Fatalf("buildLayerCache(A): %v", err)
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

	_, statsB, err := env.store.buildLayerCache(ctx, layerCacheBuildRequest{
		LayerID:       cloneB.ID,
		ParentLayerID: layerA,
	})
	if err != nil {
		t.Fatalf("buildLayerCache(B incremental): %v", err)
	}
	if statsB.Mode != layerCacheBuildModeIncremental {
		t.Fatalf("buildLayerCache(B) mode = %q, want %q", statsB.Mode, layerCacheBuildModeIncremental)
	}

	wantB, err := env.layers.ExportTree(ctx, cloneB.ID)
	if err != nil {
		t.Fatalf("ExportTree(B): %v", err)
	}
	gotB, err := env.store.LoadRawTree(ctx, cloneB.ID)
	if err != nil {
		t.Fatalf("LoadRawTree(B): %v", err)
	}
	if !reflect.DeepEqual(gotB, wantB) {
		t.Fatalf("incremental LoadRawTree(B) != ExportTree(B)")
	}
	bundleB, err := env.store.loadExt4Meta(ctx, cloneB.ID)
	if err != nil {
		t.Fatalf("loadExt4Meta(B): %v", err)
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
	_, statsC, err := env.store.buildLayerCache(ctx, layerCacheBuildRequest{
		LayerID:       cloneC.ID,
		ParentLayerID: layerA,
	})
	if err != nil {
		t.Fatalf("buildLayerCache(C fallback): %v", err)
	}
	if statsC.Mode != layerCacheBuildModeFull {
		t.Fatalf("buildLayerCache(C) mode = %q, want %q", statsC.Mode, layerCacheBuildModeFull)
	}
}

func TestLayerCacheConcurrentDeleteParentAndBuildChildNoUAF(t *testing.T) {
	env := setupLCTestEnv(t)
	ctx := context.Background()

	for iter := range 12 {
		parentID := lcCreateBaseLayer(t, env)
		if _, _, err := env.store.buildLayerCache(ctx, layerCacheBuildRequest{
			LayerID:       parentID,
			DiskSizeBytes: 128 << 20,
		}); err != nil {
			t.Fatalf("iter %d buildLayerCache(parent): %v", iter, err)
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
			delErr = env.store.deleteLayerCache(ctx, parentID)
		}()
		go func() {
			defer wg.Done()
			<-start
			_, _, buildErr = env.store.buildLayerCache(ctx, layerCacheBuildRequest{
				LayerID:       childMeta.ID,
				ParentLayerID: parentID,
				DiskSizeBytes: 128 << 20,
			})
		}()
		close(start)
		wg.Wait()

		if delErr != nil {
			t.Fatalf("iter %d deleteLayerCache(parent) failed: %v", iter, delErr)
		}
		if buildErr != nil {
			t.Fatalf("iter %d buildLayerCache(child) failed: %v", iter, buildErr)
		}

		if _, err := env.store.LoadRawTree(ctx, childMeta.ID); err != nil {
			t.Fatalf("iter %d UAF on child LoadRawTree: %v", iter, err)
		}
		if _, err := env.store.loadExt4Meta(ctx, childMeta.ID); err != nil {
			t.Fatalf("iter %d UAF on child loadExt4Meta: %v", iter, err)
		}
		if err := env.store.deleteLayerCache(ctx, childMeta.ID); err != nil {
			t.Fatalf("iter %d deleteLayerCache(child): %v", iter, err)
		}
	}

	if refs := lcCountTableRows(t, env.pool, "volume.layer_cache_object_refs"); refs != 0 {
		t.Fatalf("leaked layer_cache_object_refs after concurrent race test: %d", refs)
	}
	if pending := lcCountTableRows(t, env.pool, "volume.layer_cache_pending_object_deletes"); pending != 0 {
		t.Fatalf("leaked layer_cache_pending_object_deletes after concurrent race test: %d", pending)
	}
}

func TestLayerCacheConcurrentSingleflightSameLayer(t *testing.T) {
	env := setupLCTestEnv(t)
	ctx := context.Background()
	layerID := lcCreateBaseLayer(t, env)

	const workers = 8
	start := make(chan struct{})
	entries := make([]layerCacheEntry, workers)
	errs := make([]error, workers)
	var wg sync.WaitGroup
	for i := range workers {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-start
			e, _, err := env.store.buildLayerCache(ctx, layerCacheBuildRequest{LayerID: layerID})
			entries[idx] = e
			errs[idx] = err
		}(i)
	}
	close(start)
	wg.Wait()

	for i := range workers {
		if errs[i] != nil {
			t.Fatalf("worker %d buildLayerCache failed: %v", i, errs[i])
		}
		if !reflect.DeepEqual(entries[i].RawMetaExtents, entries[0].RawMetaExtents) {
			t.Fatalf("worker %d got divergent raw extents", i)
		}
	}
	if err := env.store.deleteLayerCache(ctx, layerID); err != nil {
		t.Fatalf("deleteLayerCache: %v", err)
	}
	if refs := lcCountTableRows(t, env.pool, "volume.layer_cache_object_refs"); refs != 0 {
		t.Fatalf("leaked layer_cache_object_refs: %d", refs)
	}
}

func TestLayerCacheWorkerTaskRunnerIntegration(t *testing.T) {
	env := setupLCTestEnv(t)
	ctx := context.Background()

	vol, c0, err := env.store.CreateVolume(ctx, CreateVolumeOptions{Name: "lc-worker-ok"})
	if err != nil {
		t.Fatalf("CreateVolume(ok): %v", err)
	}

	volFail, cFail, err := env.store.CreateVolume(ctx, CreateVolumeOptions{Name: "lc-worker-fail"})
	if err != nil {
		t.Fatalf("CreateVolume(fail): %v", err)
	}
	tx, err := env.pool.Begin(ctx)
	if err != nil {
		t.Fatalf("Begin tx: %v", err)
	}
	if _, err := env.tasks.CancelPendingTx(ctx, tx, []task.TaskID{cFail.CacheTaskID}, "replaced_by_test"); err != nil {
		_ = tx.Rollback(ctx)
		t.Fatalf("CancelPendingTx(cFail): %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("Commit tx: %v", err)
	}

	runner, err := task.NewRunner(task.RunnerOptions{
		DB:           env.pool,
		WorkerID:     "vol-lc-worker-1",
		Concurrency:  2,
		PollInterval: 20 * time.Millisecond,
		BaseBackoff:  10 * time.Millisecond,
		MaxBackoff:   50 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("task.NewRunner: %v", err)
	}
	if err := RegisterTaskHandlers(runner, env.store); err != nil {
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

	done0 := lcWaitForTaskTerminal(t, env.tasks, c0.CacheTaskID)
	if done0.Status != task.StatusSuccess {
		t.Fatalf("c0 task = (status=%s err=%s), want success", done0.Status, done0.LastError)
	}
	var res0 buildLayerCacheResult
	if err := json.Unmarshal(done0.Result, &res0); err != nil || res0.LayerID != c0.LayerID || res0.Mode != layerCacheBuildModeFull {
		t.Fatalf("unexpected c0 result: %s (%v)", string(done0.Result), err)
	}
	gotC0, err := env.store.GetCommit(ctx, vol.ID, c0.ID)
	if err != nil || gotC0.Status != CommitStatusSuccess {
		t.Fatalf("GetCommit(c0) = (%+v, %v), want success", gotC0, err)
	}

	payloadHit, _ := json.Marshal(buildLayerCachePayload{
		VolumeID:      string(vol.ID),
		CommitID:      "nonexistent-commit-id",
		LayerID:       c0.LayerID,
		DiskSizeBytes: 128 << 20,
	})
	tHit, err := env.tasks.Enqueue(ctx, task.EnqueueRequest{
		Module:      TaskModule,
		Kind:        TaskKindBuildLayerCache,
		Payload:     payloadHit,
		MaxAttempts: 3,
	})
	if err != nil {
		t.Fatalf("Enqueue tHit: %v", err)
	}
	doneHit := lcWaitForTaskTerminal(t, env.tasks, tHit.ID)
	if doneHit.Status != task.StatusSuccess {
		t.Fatalf("tHit = (status=%s err=%s), want success swallowing missing commit", doneHit.Status, doneHit.LastError)
	}
	var resHit buildLayerCacheResult
	if err := json.Unmarshal(doneHit.Result, &resHit); err != nil || resHit.LayerID != c0.LayerID || resHit.Mode != layerCacheBuildModeHit {
		t.Fatalf("unexpected tHit result: %s (%v)", string(doneHit.Result), err)
	}

	payloadMissing, _ := json.Marshal(buildLayerCachePayload{
		VolumeID:      string(vol.ID),
		CommitID:      "commit-deleted",
		LayerID:       "nonexistent-layer-id",
		DiskSizeBytes: 128 << 20,
	})
	tMissing, err := env.tasks.Enqueue(ctx, task.EnqueueRequest{
		Module:      TaskModule,
		Kind:        TaskKindBuildLayerCache,
		Payload:     payloadMissing,
		MaxAttempts: 3,
	})
	if err != nil {
		t.Fatalf("Enqueue tMissing: %v", err)
	}
	doneMissing := lcWaitForTaskTerminal(t, env.tasks, tMissing.ID)
	if doneMissing.Status != task.StatusSuccess {
		t.Fatalf("tMissing status = %s, want success (skipped)", doneMissing.Status)
	}
	var resMissing buildLayerCacheResult
	if err := json.Unmarshal(doneMissing.Result, &resMissing); err != nil || !resMissing.Skipped || resMissing.Reason != "layer_deleted" {
		t.Fatalf("unexpected tMissing result: %s", string(doneMissing.Result))
	}

	unsealed, err := env.layers.Create(ctx)
	if err != nil {
		t.Fatalf("Create unsealed: %v", err)
	}
	payloadFail, _ := json.Marshal(buildLayerCachePayload{
		VolumeID:      string(volFail.ID),
		CommitID:      string(cFail.ID),
		LayerID:       unsealed.ID,
		DiskSizeBytes: 128 << 20,
	})
	tFail, err := env.tasks.Enqueue(ctx, task.EnqueueRequest{
		Module:      TaskModule,
		Kind:        TaskKindBuildLayerCache,
		Payload:     payloadFail,
		MaxAttempts: 3,
	})
	if err != nil {
		t.Fatalf("Enqueue tFail: %v", err)
	}
	doneFail := lcWaitForTaskTerminal(t, env.tasks, tFail.ID)
	if doneFail.Status != task.StatusFailed || doneFail.Attempt != 1 {
		t.Fatalf("tFail = (status=%s attempt=%d), want (failed, 1)", doneFail.Status, doneFail.Attempt)
	}
	gotCFail, err := env.store.GetCommit(ctx, volFail.ID, cFail.ID)
	if err != nil || gotCFail.Status != CommitStatusFailed || gotCFail.StatusError == "" {
		t.Fatalf("GetCommit(cFail) = (%+v, %v), want failed with status_error", gotCFail, err)
	}
}
