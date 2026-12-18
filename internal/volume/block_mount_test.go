package volume

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/starsrc/bowl/internal/layer"
	"github.com/starsrc/bowl/internal/layercache"
	"github.com/starsrc/bowl/internal/layercache/ext4meta"
	"github.com/starsrc/bowl/internal/objectstore"
	"github.com/starsrc/bowl/internal/objectstore/pgtest"
	"github.com/starsrc/bowl/internal/task"
)

type blockTestEnv struct {
	*testEnv
	layerCache   layercache.Store
	blockDataDir string
}

func newBlockTestEnv(t *testing.T, defaultMaxBytes int64) *blockTestEnv {
	t.Helper()

	pool := pgtest.OpenPool(t)
	ctx := context.Background()

	objStore, err := objectstore.New(ctx, objectstore.Options{
		DataDir: filepath.Join(t.TempDir(), "objects"),
	})
	if err != nil {
		t.Fatalf("objectstore.New() error = %v", err)
	}

	layerStore, err := layer.New(ctx, layer.Options{
		DB:      pool,
		Objects: objStore,
	})
	if err != nil {
		t.Fatalf("layer.New() error = %v", err)
	}

	taskStore, err := task.New(ctx, task.Options{
		DB: pool,
	})
	if err != nil {
		t.Fatalf("task.New() error = %v", err)
	}

	cacheStore, err := layercache.New(ctx, layercache.Options{
		DB:                  pool,
		Layers:              layerStore,
		Objects:             objStore,
		DefaultExt4DiskSize: defaultMaxBytes,
	})
	if err != nil {
		t.Fatalf("layercache.New() error = %v", err)
	}

	blockDir := filepath.Join(t.TempDir(), "block-data")
	volStore, err := New(ctx, Options{
		DB:                    pool,
		Layers:                layerStore,
		Tasks:                 taskStore,
		LayerCache:            cacheStore,
		BlockDataDir:          blockDir,
		MaxCachedImages:       4,
		DefaultVolumeMaxBytes: defaultMaxBytes,
	})
	if err != nil {
		t.Fatalf("volume.New() error = %v", err)
	}

	cacheDeleter := &recordingCacheDeleter{
		onDel: func(ctx context.Context, id layer.LayerID) error {
			return cacheStore.Delete(ctx, id)
		},
	}
	runner, err := task.NewRunner(task.RunnerOptions{
		DB:              pool,
		WorkerID:        "volume-block-test-worker",
		Concurrency:     2,
		PollInterval:    20 * time.Millisecond,
		LeaseTTL:        10 * time.Second,
		ReclaimInterval: 50 * time.Millisecond,
		BaseBackoff:     10 * time.Millisecond,
		MaxBackoff:      50 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("task.NewRunner() error = %v", err)
	}
	if err := layercache.RegisterTaskHandlers(runner, cacheStore, NewCommitStatusAdapter(volStore)); err != nil {
		t.Fatalf("layercache.RegisterTaskHandlers() error = %v", err)
	}
	if err := RegisterTaskHandlers(runner, layerStore, cacheDeleter); err != nil {
		t.Fatalf("RegisterTaskHandlers() error = %v", err)
	}
	if err := runner.Start(ctx); err != nil {
		t.Fatalf("runner.Start() error = %v", err)
	}

	t.Cleanup(func() {
		stopCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = runner.Stop(stopCtx)
		_ = volStore.Close()
	})

	return &blockTestEnv{
		testEnv: &testEnv{
			pool:         pool,
			objects:      objStore,
			layers:       layerStore,
			tasks:        taskStore,
			runner:       runner,
			cacheDeleter: cacheDeleter,
			store:        volStore.(*pgStore),
		},
		layerCache:   cacheStore,
		blockDataDir: blockDir,
	}
}

func writeSyntheticExt4ToBlockMount(t *testing.T, bm *BlockMount, files map[string][]byte) {
	t.Helper()

	now := time.Unix(1700000100, 0).UTC()
	names := make([]string, 0, len(files))
	for name := range files {
		names = append(names, name)
	}
	for i := 0; i < len(names); i++ {
		for j := i + 1; j < len(names); j++ {
			if names[j] < names[i] {
				names[i], names[j] = names[j], names[i]
			}
		}
	}

	rootEntries := make([]layer.DirEntry, 0, len(names))
	inodes := make([]layer.ExportedInode, 0, 1+len(names))
	fileDataByIno := make(map[layer.Ino][]byte, len(names))

	for idx, name := range names {
		ino := layer.Ino(idx + 2)
		data := files[name]
		fileDataByIno[ino] = data
		rootEntries = append(rootEntries, layer.DirEntry{
			Name: name,
			Ino:  ino,
			Kind: layer.KindRegular,
		})
	}
	inodes = append(inodes, layer.ExportedInode{
		Attr: layer.Attr{
			Ino:   layer.RootIno,
			Kind:  layer.KindDir,
			Mode:  0o755,
			Nlink: 2,
			Atime: now,
			Mtime: now,
			Ctime: now,
		},
		ParentIno: layer.RootIno,
		Entries:   rootEntries,
	})
	for idx, name := range names {
		ino := layer.Ino(idx + 2)
		data := files[name]
		var extents []layer.FileExtent
		if len(data) > 0 {
			extents = []layer.FileExtent{
				{
					FileOffset: 0,
					Length:     int64(len(data)),
					Key:        objectstore.ObjectKey("synthetic-" + name),
				},
			}
		}
		inodes = append(inodes, layer.ExportedInode{
			Attr: layer.Attr{
				Ino:   ino,
				Kind:  layer.KindRegular,
				Mode:  0o644,
				Nlink: 1,
				Size:  int64(len(data)),
				Atime: now,
				Mtime: now,
				Ctime: now,
			},
			ParentIno: layer.RootIno,
			Extents:   extents,
		})
	}

	bundle, err := ext4meta.SynthesizeBundle(inodes, bm.Size())
	if err != nil {
		t.Fatalf("ext4meta.SynthesizeBundle: %v", err)
	}
	blockSize := int64(bundle.BlockSize)
	for _, mb := range bundle.MetaBlocks {
		if _, err := bm.WriteAt(mb.Data, int64(mb.LBA)*blockSize); err != nil {
			t.Fatalf("bm.WriteAt(meta lba=%d): %v", mb.LBA, err)
		}
	}
	for _, dr := range bundle.DataRuns {
		name := string(dr.Extent.Key[len("synthetic-"):])
		data := files[name]
		buf := make([]byte, int64(dr.BlockCount)*blockSize)
		copy(buf, data)
		if _, err := bm.WriteAt(buf, int64(dr.StartLBA)*blockSize); err != nil {
			t.Fatalf("bm.WriteAt(data %s lba=%d): %v", name, dr.StartLBA, err)
		}
	}
	if err := bm.Flush(); err != nil {
		t.Fatalf("bm.Flush: %v", err)
	}
}

func TestOpenBlockMountRequiresConfiguration(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()

	vol, _, err := env.store.CreateVolume(ctx, CreateVolumeOptions{Name: "no-block-cfg"})
	if err != nil {
		t.Fatalf("CreateVolume: %v", err)
	}
	if _, err := env.store.OpenBlockMount(ctx, AcquireMountOptions{
		VolumeID:   vol.ID,
		Branch:     "main",
		Mode:       MountModeRW,
		HolderKind: MountHolderSandbox,
		HolderID:   "sb-1",
	}); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("OpenBlockMount without LayerCache/BlockDataDir = %v, want ErrInvalidInput", err)
	}
}

func TestBlockMountPersistenceROCommitAndQuota(t *testing.T) {
	const diskSize = int64(128 << 20)
	env := newBlockTestEnv(t, diskSize)
	ctx := context.Background()

	vol, c0, err := env.store.CreateVolume(ctx, CreateVolumeOptions{
		Name: "blk-persist",
	})
	if err != nil {
		t.Fatalf("CreateVolume: %v", err)
	}
	if vol.Quota.MaxBytes != diskSize {
		t.Fatalf("vol.Quota.MaxBytes = %d, want %d", vol.Quota.MaxBytes, diskSize)
	}

	waitCtx, waitCancel := context.WithTimeout(ctx, 15*time.Second)
	defer waitCancel()
	if _, err := env.store.WaitCommitReady(waitCtx, vol.ID, c0.ID); err != nil {
		t.Fatalf("WaitCommitReady(c0): %v", err)
	}

	bm1, err := env.store.OpenBlockMount(ctx, AcquireMountOptions{
		VolumeID:   vol.ID,
		Branch:     "main",
		Mode:       MountModeRW,
		HolderKind: MountHolderSandbox,
		HolderID:   "sb-1",
		TTL:        30 * time.Second,
	})
	if err != nil {
		t.Fatalf("OpenBlockMount(rw #1): %v", err)
	}
	if bm1.ReadOnly() || bm1.BaseCommitID() != c0.ID || bm1.BaseLayerID() != c0.LayerID || bm1.ID() != "sb-1" {
		t.Fatalf("unexpected bm1 metadata: ro=%v commit=%s layer=%s id=%q", bm1.ReadOnly(), bm1.BaseCommitID(), bm1.BaseLayerID(), bm1.ID())
	}

	writeSyntheticExt4ToBlockMount(t, bm1, map[string][]byte{
		"a.txt": []byte("hello-a"),
	})
	sbSnap := make([]byte, 4096)
	if _, err := bm1.ReadAt(sbSnap, 0); err != nil {
		t.Fatalf("bm1.ReadAt(0): %v", err)
	}

	if err := bm1.Close(ctx); err != nil {
		t.Fatalf("bm1.Close(): %v", err)
	}
	if err := bm1.Close(ctx); err != nil {
		t.Fatalf("second bm1.Close(): %v", err)
	}

	br, err := env.store.GetBranch(ctx, vol.ID, "main")
	if err != nil {
		t.Fatalf("GetBranch(main): %v", err)
	}
	if br.CommitID != c0.ID || !br.UpperDirty {
		t.Fatalf("branch after dirty BlockMount.Close = %+v, want CommitID=%s UpperDirty=true", br, c0.ID)
	}
	deltaDir := env.store.branchDeltaDir(vol.ID, "main")
	for _, f := range []string{"state.json", "active.delta", "active.idx"} {
		if _, err := os.Stat(filepath.Join(deltaDir, f)); err != nil {
			t.Fatalf("expected persisted delta file %s: %v", f, err)
		}
	}

	if _, err := env.store.CreateBranch(ctx, vol.ID, "other", string(c0.ID)); err != nil {
		t.Fatalf("CreateBranch(other): %v", err)
	}
	env.mustWriteAndCommit(t, vol.ID, "other", "/o.txt", []byte("o"), WritePathOptions{}, CommitOptions{})
	if _, err := env.store.Merge(ctx, vol.ID, "main", "other", MergeOptions{}); !errors.Is(err, ErrUpperDirty) {
		t.Fatalf("Merge onto dirty block branch = %v, want ErrUpperDirty", err)
	}

	bmRO, err := env.store.OpenBlockMount(ctx, AcquireMountOptions{
		VolumeID:   vol.ID,
		Branch:     "main",
		Mode:       MountModeRO,
		HolderKind: MountHolderSandbox,
		HolderID:   "sb-ro",
		TTL:        30 * time.Second,
	})
	if err != nil {
		t.Fatalf("OpenBlockMount(ro): %v", err)
	}
	if !bmRO.ReadOnly() {
		t.Fatalf("expected bmRO.ReadOnly() == true")
	}
	sbRO := make([]byte, 4096)
	if _, err := bmRO.ReadAt(sbRO, 0); err != nil {
		t.Fatalf("bmRO.ReadAt(0): %v", err)
	}
	if !bytes.Equal(sbRO, sbSnap) {
		t.Fatalf("RO BlockMount did not see persisted dirty blocks")
	}
	if _, err := bmRO.WriteAt([]byte("x"), 0); !errors.Is(err, ErrReadOnly) {
		t.Fatalf("bmRO.WriteAt = %v, want ErrReadOnly", err)
	}
	if err := bmRO.Discard(0, 4096); !errors.Is(err, ErrReadOnly) {
		t.Fatalf("bmRO.Discard = %v, want ErrReadOnly", err)
	}
	if _, err := bmRO.Snapshot(); !errors.Is(err, ErrReadOnly) {
		t.Fatalf("bmRO.Snapshot = %v, want ErrReadOnly", err)
	}
	if err := bmRO.Close(ctx); err != nil {
		t.Fatalf("bmRO.Close(): %v", err)
	}
	if _, err := os.Stat(filepath.Join(deltaDir, "state.json")); err != nil {
		t.Fatalf("RO Close must not delete state.json: %v", err)
	}

	bm2, err := env.store.OpenBlockMount(ctx, AcquireMountOptions{
		VolumeID:   vol.ID,
		Branch:     "main",
		Mode:       MountModeRW,
		HolderKind: MountHolderSandbox,
		HolderID:   "sb-2",
		TTL:        30 * time.Second,
	})
	if err != nil {
		t.Fatalf("OpenBlockMount(rw #2): %v", err)
	}
	sbRW2 := make([]byte, 4096)
	if _, err := bm2.ReadAt(sbRW2, 0); err != nil {
		t.Fatalf("bm2.ReadAt(0): %v", err)
	}
	if !bytes.Equal(sbRW2, sbSnap) {
		t.Fatalf("reopened RW BlockMount did not see persisted dirty blocks")
	}
	if _, err := bm2.Heartbeat(ctx, 45*time.Second); err != nil {
		t.Fatalf("bm2.Heartbeat: %v", err)
	}

	writeSyntheticExt4ToBlockMount(t, bm2, map[string][]byte{
		"a.txt": []byte("hello-a"),
		"b.txt": []byte("hello-b"),
	})
	snap1, err := bm2.Snapshot()
	if err != nil {
		t.Fatalf("bm2.Snapshot(): %v", err)
	}
	c1, err := bm2.Commit(ctx, snap1, CommitOptions{Message: "commit a+b", Author: "vm"})
	if err != nil {
		t.Fatalf("bm2.Commit(): %v", err)
	}
	if bm2.BaseCommitID() != c1.ID || bm2.BaseLayerID() != c1.LayerID {
		t.Fatalf("bm2 base after Commit = (%s, %s), want (%s, %s)", bm2.BaseCommitID(), bm2.BaseLayerID(), c1.ID, c1.LayerID)
	}
	if got := env.mustReadFile(t, vol.ID, "main", "/a.txt"); got != "hello-a" {
		t.Fatalf("/a.txt = %q, want hello-a", got)
	}
	if got := env.mustReadFile(t, vol.ID, "main", "/b.txt"); got != "hello-b" {
		t.Fatalf("/b.txt = %q, want hello-b", got)
	}

	writeSyntheticExt4ToBlockMount(t, bm2, map[string][]byte{
		"a.txt": []byte("hello-a"),
		"b.txt": []byte("hello-b"),
		"c.txt": []byte("hello-c"),
	})
	if err := bm2.Close(ctx); err != nil {
		t.Fatalf("bm2.Close(): %v", err)
	}
	for _, f := range []string{"state.json", "committed.delta", "committed.idx", "active.delta", "active.idx"} {
		if _, err := os.Stat(filepath.Join(deltaDir, f)); err != nil {
			t.Fatalf("expected persisted file %s after post-commit dirty close: %v", f, err)
		}
	}

	if _, err := env.store.WaitCommitReady(waitCtx, vol.ID, c1.ID); err != nil {
		t.Fatalf("WaitCommitReady(c1): %v", err)
	}
	bm3, err := env.store.OpenBlockMount(ctx, AcquireMountOptions{
		VolumeID:   vol.ID,
		Branch:     "main",
		Mode:       MountModeRW,
		HolderKind: MountHolderSandbox,
		HolderID:   "sb-3",
		TTL:        30 * time.Second,
	})
	if err != nil {
		t.Fatalf("OpenBlockMount(rw #3): %v", err)
	}

	if _, err := env.store.UpdateQuota(ctx, vol.ID, Quota{MaxBytes: diskSize, MaxFiles: 2}); err != nil {
		t.Fatalf("UpdateQuota(MaxFiles=2): %v", err)
	}
	snapQuota, err := bm3.Snapshot()
	if err != nil {
		t.Fatalf("bm3.Snapshot(quota): %v", err)
	}
	if _, err := bm3.Commit(ctx, snapQuota, CommitOptions{Message: "over quota"}); !errors.Is(err, ErrQuotaExceeded) {
		t.Fatalf("bm3.Commit(over quota) = %v, want ErrQuotaExceeded", err)
	}
	if err := bm3.AbortSnapshot(snapQuota); err != nil {
		t.Fatalf("bm3.AbortSnapshot(quota): %v", err)
	}

	if _, err := env.store.UpdateQuota(ctx, vol.ID, Quota{MaxBytes: diskSize, MaxFiles: 100}); err != nil {
		t.Fatalf("UpdateQuota(restore): %v", err)
	}
	snap2, err := bm3.Snapshot()
	if err != nil {
		t.Fatalf("bm3.Snapshot(c2): %v", err)
	}
	c2, err := bm3.Commit(ctx, snap2, CommitOptions{Message: "commit c2"})
	if err != nil {
		t.Fatalf("bm3.Commit(c2): %v", err)
	}
	if got := env.mustReadFile(t, vol.ID, string(c2.ID), "/a.txt"); got != "hello-a" {
		t.Fatalf("c2 /a.txt = %q", got)
	}
	if got := env.mustReadFile(t, vol.ID, string(c2.ID), "/b.txt"); got != "hello-b" {
		t.Fatalf("c2 /b.txt = %q", got)
	}
	if got := env.mustReadFile(t, vol.ID, string(c2.ID), "/c.txt"); got != "hello-c" {
		t.Fatalf("c2 /c.txt = %q", got)
	}

	if err := bm3.Close(ctx); err != nil {
		t.Fatalf("bm3.Close(): %v", err)
	}
	if _, err := os.Stat(deltaDir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected clean Close to remove %s, stat err = %v", deltaDir, err)
	}
	brClean, err := env.store.GetBranch(ctx, vol.ID, "main")
	if err != nil || brClean.UpperDirty {
		t.Fatalf("branch after clean Close = (%+v, %v), want UpperDirty=false", brClean, err)
	}
}

func TestBlockMountDeltaCleanupOnDiscardResetDelete(t *testing.T) {
	const diskSize = int64(128 << 20)
	env := newBlockTestEnv(t, diskSize)
	ctx := context.Background()

	vol, c0, err := env.store.CreateVolume(ctx, CreateVolumeOptions{Name: "blk-cleanup"})
	if err != nil {
		t.Fatalf("CreateVolume: %v", err)
	}
	waitCtx, waitCancel := context.WithTimeout(ctx, 15*time.Second)
	defer waitCancel()
	if _, err := env.store.WaitCommitReady(waitCtx, vol.ID, c0.ID); err != nil {
		t.Fatalf("WaitCommitReady(c0): %v", err)
	}

	makeDirty := func(branch string) string {
		t.Helper()
		bm, err := env.store.OpenBlockMount(ctx, AcquireMountOptions{
			VolumeID:   vol.ID,
			Branch:     branch,
			Mode:       MountModeRW,
			HolderKind: MountHolderSandbox,
			HolderID:   "sb-" + branch,
			TTL:        30 * time.Second,
		})
		if err != nil {
			t.Fatalf("OpenBlockMount(%s): %v", branch, err)
		}
		writeSyntheticExt4ToBlockMount(t, bm, map[string][]byte{"dirty.txt": []byte("x")})
		if err := bm.Close(ctx); err != nil {
			t.Fatalf("bm.Close(%s): %v", branch, err)
		}
		dir := env.store.branchDeltaDir(vol.ID, branch)
		if _, err := os.Stat(filepath.Join(dir, "state.json")); err != nil {
			t.Fatalf("expected state.json in %s: %v", dir, err)
		}
		return dir
	}

	mainDir := makeDirty("main")
	br, err := env.store.DiscardUpper(ctx, vol.ID, "main")
	if err != nil || br.UpperDirty {
		t.Fatalf("DiscardUpper(main) = (%+v, %v)", br, err)
	}
	if _, err := os.Stat(mainDir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("DiscardUpper did not remove %s: %v", mainDir, err)
	}

	if _, err := env.store.CreateBranch(ctx, vol.ID, "b-reset", "main"); err != nil {
		t.Fatalf("CreateBranch(b-reset): %v", err)
	}
	resetDir := makeDirty("b-reset")
	if _, err := env.store.ResetBranch(ctx, vol.ID, "b-reset", string(c0.ID), ResetBranchOptions{}); err != nil {
		t.Fatalf("ResetBranch(b-reset): %v", err)
	}
	if _, err := os.Stat(resetDir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("ResetBranch did not remove %s: %v", resetDir, err)
	}

	if _, err := env.store.CreateBranch(ctx, vol.ID, "b-del", "main"); err != nil {
		t.Fatalf("CreateBranch(b-del): %v", err)
	}
	delDir := makeDirty("b-del")
	if err := env.store.DeleteBranch(ctx, vol.ID, "b-del"); err != nil {
		t.Fatalf("DeleteBranch(b-del): %v", err)
	}
	if _, err := os.Stat(delDir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("DeleteBranch did not remove %s: %v", delDir, err)
	}

	_ = makeDirty("main")
	volDir := env.store.volumeDeltaDir(vol.ID)
	if err := env.store.DeleteVolume(ctx, vol.ID); err != nil {
		t.Fatalf("DeleteVolume: %v", err)
	}
	if _, err := os.Stat(volDir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("DeleteVolume did not remove %s: %v", volDir, err)
	}
}
