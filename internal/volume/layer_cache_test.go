package volume

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"sync"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/starsrc/bowl/internal/layer"
	"github.com/starsrc/bowl/internal/objectstore"
	"github.com/starsrc/bowl/internal/objectstore/pgtest"
	"github.com/starsrc/bowl/internal/volume/ext4meta"
)

type lcTestEnv struct {
	pool    *pgxpool.Pool
	objects objectstore.Store
	layers  layer.Store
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
	rawStore, err := New(ctx, Options{
		DB:                    pool,
		Layers:                layers,
		Objects:               objects,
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

func TestLayerCacheBuildFullHitAndLoad(t *testing.T) {
	env := setupLCTestEnv(t)
	ctx := context.Background()

	if _, _, err := env.store.buildLayerCache(nil, LayerCacheBuildRequest{LayerID: "l1"}); !errors.Is(err, ErrNilContext) {
		t.Fatalf("buildLayerCache(nil ctx) = %v, want ErrNilContext", err)
	}
	if _, _, err := env.store.buildLayerCache(ctx, LayerCacheBuildRequest{LayerID: ""}); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("buildLayerCache(empty layer) = %v, want ErrInvalidInput", err)
	}
	if _, _, err := env.store.buildLayerCache(ctx, LayerCacheBuildRequest{LayerID: "missing-layer"}); !errors.Is(err, layer.ErrNotFound) {
		t.Fatalf("buildLayerCache(missing) = %v, want layer.ErrNotFound", err)
	}

	unsealed, err := env.layers.Create(ctx)
	if err != nil {
		t.Fatalf("Create unsealed: %v", err)
	}
	if _, _, err := env.store.buildLayerCache(ctx, LayerCacheBuildRequest{LayerID: unsealed.ID}); !errors.Is(err, layer.ErrNotSealed) {
		t.Fatalf("buildLayerCache(unsealed) = %v, want layer.ErrNotSealed", err)
	}

	baseID := lcCreateBaseLayer(t, env)
	entry, stats, err := env.store.buildLayerCache(ctx, LayerCacheBuildRequest{LayerID: baseID})
	if err != nil {
		t.Fatalf("buildLayerCache(base): %v", err)
	}
	if stats.Mode != LayerCacheBuildModeFull {
		t.Fatalf("stats.Mode = %q, want %q", stats.Mode, LayerCacheBuildModeFull)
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

	hitEntry, hitStats, err := env.store.buildLayerCache(ctx, LayerCacheBuildRequest{LayerID: baseID})
	if err != nil {
		t.Fatalf("buildLayerCache(hit): %v", err)
	}
	if hitStats.Mode != LayerCacheBuildModeHit || !reflect.DeepEqual(hitEntry.RawMetaExtents, entry.RawMetaExtents) {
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
	entryA, statsA, err := env.store.buildLayerCache(ctx, LayerCacheBuildRequest{
		LayerID:       layerA,
		DiskSizeBytes: 128 << 20,
	})
	if err != nil || statsA.Mode != LayerCacheBuildModeFull {
		t.Fatalf("buildLayerCache(A) = (%+v, %v)", statsA, err)
	}

	cloneB, err := env.layers.Clone(ctx, layerA)
	if err != nil {
		t.Fatalf("Clone A->B: %v", err)
	}
	if _, err := env.layers.Seal(ctx, cloneB.ID); err != nil {
		t.Fatalf("Seal B: %v", err)
	}

	entryB, statsB, err := env.store.buildLayerCache(ctx, LayerCacheBuildRequest{
		LayerID:       cloneB.ID,
		ParentLayerID: layerA,
		DiskSizeBytes: 128 << 20,
	})
	if err != nil {
		t.Fatalf("buildLayerCache(B): %v", err)
	}
	if statsB.Mode != LayerCacheBuildModeShared {
		t.Fatalf("buildLayerCache(B) mode = %q, want %q", statsB.Mode, LayerCacheBuildModeShared)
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
	entryC, statsC, err := env.store.buildLayerCache(ctx, LayerCacheBuildRequest{
		LayerID:       cloneC.ID,
		ParentLayerID: cloneB.ID,
		DiskSizeBytes: 256 << 20,
	})
	if err != nil {
		t.Fatalf("buildLayerCache(C): %v", err)
	}
	if statsC.Mode != LayerCacheBuildModeSharedRaw {
		t.Fatalf("buildLayerCache(C) mode = %q, want %q", statsC.Mode, LayerCacheBuildModeSharedRaw)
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
	entryA, _, err := env.store.buildLayerCache(ctx, LayerCacheBuildRequest{LayerID: layerA})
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

	_, statsB, err := env.store.buildLayerCache(ctx, LayerCacheBuildRequest{
		LayerID:       cloneB.ID,
		ParentLayerID: layerA,
	})
	if err != nil {
		t.Fatalf("buildLayerCache(B incremental): %v", err)
	}
	if statsB.Mode != LayerCacheBuildModeIncremental {
		t.Fatalf("buildLayerCache(B) mode = %q, want %q", statsB.Mode, LayerCacheBuildModeIncremental)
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
	_, statsC, err := env.store.buildLayerCache(ctx, LayerCacheBuildRequest{
		LayerID:       cloneC.ID,
		ParentLayerID: layerA,
	})
	if err != nil {
		t.Fatalf("buildLayerCache(C fallback): %v", err)
	}
	if statsC.Mode != LayerCacheBuildModeFull {
		t.Fatalf("buildLayerCache(C) mode = %q, want %q", statsC.Mode, LayerCacheBuildModeFull)
	}
}

func TestLayerCacheConcurrentDeleteParentAndBuildChildNoUAF(t *testing.T) {
	env := setupLCTestEnv(t)
	ctx := context.Background()

	for iter := range 12 {
		parentID := lcCreateBaseLayer(t, env)
		if _, _, err := env.store.buildLayerCache(ctx, LayerCacheBuildRequest{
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
			_, _, buildErr = env.store.buildLayerCache(ctx, LayerCacheBuildRequest{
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
			e, _, err := env.store.buildLayerCache(ctx, LayerCacheBuildRequest{LayerID: layerID})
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
