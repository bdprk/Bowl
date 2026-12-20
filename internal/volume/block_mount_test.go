package volume

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/starsrc/bowl/internal/layer"
	"github.com/starsrc/bowl/internal/objectstore"
	"github.com/starsrc/bowl/internal/objectstore/pgtest"
	"github.com/starsrc/bowl/internal/volume/ext4blk"
	"github.com/starsrc/bowl/internal/volume/ext4meta"
)

type blockTestEnv struct {
	*testEnv
	blockDataDir string
	objectsDir   string
}

func newBlockTestEnv(t *testing.T, defaultMaxBytes int64) *blockTestEnv {
	t.Helper()

	pool := pgtest.OpenPool(t)
	ctx := context.Background()

	objectsDir := filepath.Join(t.TempDir(), "objects")
	objStore, err := objectstore.New(ctx, objectstore.Options{
		DataDir: objectsDir,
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

	outbox := newTestOutbox(true, true)

	blockDir := filepath.Join(t.TempDir(), "block-data")
	volStore, err := New(ctx, Options{
		DB:                    pool,
		Layers:                layerStore,
		Objects:               objStore,
		Outbox:                outbox,
		BlockDataDir:          blockDir,
		MaxCachedImages:       4,
		DefaultVolumeMaxBytes: defaultMaxBytes,
	})
	if err != nil {
		outbox.close()
		t.Fatalf("volume.New() error = %v", err)
	}
	outbox.attach(volStore)

	t.Cleanup(func() {
		outbox.close()
		_ = volStore.Close()
	})

	return &blockTestEnv{
		testEnv: &testEnv{
			pool:    pool,
			objects: objStore,
			layers:  layerStore,
			outbox:  outbox,
			store:   volStore.(*pgStore),
		},
		blockDataDir: blockDir,
		objectsDir:   objectsDir,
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
		t.Fatalf("OpenBlockMount without BlockDataDir = %v, want ErrInvalidInput", err)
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

func applyDebugfsMutations(t *testing.T, dev *ext4blk.CoWDevice, cmds []string) {
	t.Helper()
	if _, err := exec.LookPath("debugfs"); err != nil {
		t.Skip("debugfs not installed")
	}

	tmpDir := t.TempDir()
	imgPath := filepath.Join(tmpDir, "disk.img")
	f, err := os.Create(imgPath)
	if err != nil {
		t.Fatalf("Create temp img: %v", err)
	}
	if err := f.Truncate(dev.Size()); err != nil {
		_ = f.Close()
		t.Fatalf("Truncate temp img: %v", err)
	}

	const bs = 4096
	totalBlocks := dev.Size() / bs
	origBlocks := make(map[int64][]byte)
	buf := make([]byte, bs)
	zeroBlk := make([]byte, bs)
	for blk := range totalBlocks {
		off := blk * bs
		if _, err := dev.ReadAt(buf, off); err != nil {
			_ = f.Close()
			t.Fatalf("dev.ReadAt blk %d: %v", blk, err)
		}
		if !bytes.Equal(buf, zeroBlk) {
			cp := slices.Clone(buf)
			origBlocks[blk] = cp
			if _, err := f.WriteAt(cp, off); err != nil {
				_ = f.Close()
				t.Fatalf("WriteAt temp img: %v", err)
			}
		}
	}
	if err := f.Close(); err != nil {
		t.Fatalf("Close temp img: %v", err)
	}

	cmdFile := filepath.Join(tmpDir, "cmds.txt")
	if err := os.WriteFile(cmdFile, []byte(strings.Join(cmds, "\n")+"\n"), 0o644); err != nil {
		t.Fatalf("WriteFile cmds: %v", err)
	}

	out, err := exec.Command("debugfs", "-w", "-f", cmdFile, imgPath).CombinedOutput()
	if err != nil {
		t.Fatalf("debugfs failed: %v\noutput:\n%s", err, string(out))
	}

	if fsckPath, err := exec.LookPath("fsck.ext4"); err == nil {
		fsckOut, fsckErr := exec.Command(fsckPath, "-fn", imgPath).CombinedOutput()
		if fsckErr != nil {
			t.Fatalf("fsck.ext4 failed: %v\noutput:\n%s", fsckErr, string(fsckOut))
		}
	}

	rf, err := os.Open(imgPath)
	if err != nil {
		t.Fatalf("Open modified img: %v", err)
	}
	defer rf.Close()

	for blk := range totalBlocks {
		off := blk * bs
		if _, err := rf.ReadAt(buf, off); err != nil {
			t.Fatalf("rf.ReadAt blk %d: %v", blk, err)
		}
		orig, hadOrig := origBlocks[blk]
		if !hadOrig {
			if bytes.Equal(buf, zeroBlk) {
				continue
			}
		} else if bytes.Equal(buf, orig) {
			continue
		}
		if _, err := dev.WriteAt(buf, off); err != nil {
			t.Fatalf("dev.WriteAt dirty blk %d: %v", blk, err)
		}
	}
}

func TestEndToEndMultiRoundHotCommitReplayAndDiff(t *testing.T) {
	env := newBlockTestEnv(t, 128<<20)
	ctx := context.Background()

	vol, initCommit, err := env.store.CreateVolume(ctx, CreateVolumeOptions{
		Name: "ext4blk-e2e",
		Kind: VolumeKindData,
	})
	if err != nil {
		t.Fatalf("CreateVolume: %v", err)
	}
	if _, err := env.store.WaitCommitReady(ctx, vol.ID, initCommit.ID); err != nil {
		t.Fatalf("WaitCommitReady init: %v", err)
	}

	upper0, err := env.store.Upper(ctx, vol.ID, vol.DefaultBranch)
	if err != nil {
		t.Fatalf("Upper: %v", err)
	}
	etcDir, err := upper0.Mkdir(ctx, layer.RootIno, "etc", layer.CreateMeta{Mode: 0o755})
	if err != nil {
		t.Fatalf("Mkdir etc: %v", err)
	}
	appFile, err := upper0.CreateFile(ctx, etcDir.Ino, "app.conf", layer.CreateMeta{Mode: 0o644})
	if err != nil {
		t.Fatalf("CreateFile app.conf: %v", err)
	}
	if _, err := upper0.WriteAt(ctx, appFile.Ino, []byte("version=1\n"), 0); err != nil {
		t.Fatalf("WriteAt app.conf: %v", err)
	}
	if err := upper0.SetXattr(ctx, appFile.Ino, "user.env", []byte("dev")); err != nil {
		t.Fatalf("SetXattr app.conf: %v", err)
	}
	oldFile, err := upper0.CreateFile(ctx, etcDir.Ino, "obsolete.txt", layer.CreateMeta{Mode: 0o600})
	if err != nil {
		t.Fatalf("CreateFile obsolete.txt: %v", err)
	}
	if _, err := upper0.WriteAt(ctx, oldFile.Ino, []byte("delete-me"), 0); err != nil {
		t.Fatalf("WriteAt obsolete.txt: %v", err)
	}
	keepFile, err := upper0.CreateFile(ctx, layer.RootIno, "untouched.bin", layer.CreateMeta{Mode: 0o644})
	if err != nil {
		t.Fatalf("CreateFile untouched.bin: %v", err)
	}
	untouchedPayload := bytes.Repeat([]byte("UNT-"), 2048)
	if _, err := upper0.WriteAt(ctx, keepFile.Ino, untouchedPayload, 0); err != nil {
		t.Fatalf("WriteAt untouched.bin: %v", err)
	}
	if err := upper0.Close(ctx); err != nil {
		t.Fatalf("upper0.Close: %v", err)
	}

	c1, err := env.store.Commit(ctx, vol.ID, vol.DefaultBranch, CommitOptions{
		ExpectedParent: initCommit.ID,
		Message:        "c1 base",
	})
	if err != nil {
		t.Fatalf("Commit c1: %v", err)
	}
	c1Ready, err := env.store.WaitCommitReady(ctx, vol.ID, c1.ID)
	if err != nil {
		t.Fatalf("WaitCommitReady c1: %v", err)
	}

	ic, err := ext4blk.NewImageCache(filepath.Join(t.TempDir(), "imgcache"), 4)
	if err != nil {
		t.Fatalf("NewImageCache: %v", err)
	}
	defer ic.Close()

	sharedImg, err := ic.Acquire(ctx, c1Ready.LayerID, func(ctx context.Context) (*ext4meta.Bundle, error) {
		return env.store.loadExt4Meta(ctx, c1Ready.LayerID)
	}, env.store)
	if err != nil {
		t.Fatalf("ImageCache.Acquire c1: %v", err)
	}
	defer sharedImg.Release()

	dev, err := ext4blk.NewCoWDevice(sharedImg, filepath.Join(t.TempDir(), "cow"), "test-e2e", false)
	if err != nil {
		t.Fatalf("NewCoWDevice: %v", err)
	}
	defer dev.Close()

	payloadDir := t.TempDir()
	v2Path := filepath.Join(payloadDir, "app_v2.conf")
	v2Content := []byte("version=2\nfeature=hot-commit\n")
	if err := os.WriteFile(v2Path, v2Content, 0o644); err != nil {
		t.Fatalf("WriteFile v2: %v", err)
	}
	bigPath := filepath.Join(payloadDir, "big.bin")
	bigContent := bytes.Repeat([]byte{0x5A, 0xA5, 0x11, 0x22}, 8192)
	if err := os.WriteFile(bigPath, bigContent, 0o644); err != nil {
		t.Fatalf("WriteFile big: %v", err)
	}

	longSymTarget := "/very/long/symlink/target/" + strings.Repeat("segment/", 10) + "leaf.txt"

	applyDebugfsMutations(t, dev, []string{
		"rm /etc/obsolete.txt",
		"rm /etc/app.conf",
		fmt.Sprintf("write %s /etc/app.conf", v2Path),
		"ea_set /etc/app.conf user.env prod",
		"ea_set /etc/app.conf user.owner sandbox",
		"mkdir /data",
		fmt.Sprintf("write %s /data/big.bin", bigPath),
		"ln /data/big.bin /data/big_hardlink.bin",
		"set_inode_field /data/big.bin links_count 2",
		"symlink /etc/app.link /etc/app.conf",
		fmt.Sprintf("symlink /data/long.link %s", longSymTarget),
	})

	snapC2, err := dev.Snapshot()
	if err != nil {
		t.Fatalf("Snapshot C2: %v", err)
	}
	upperC2, err := env.store.Upper(ctx, vol.ID, vol.DefaultBranch)
	if err != nil {
		t.Fatalf("Upper C2: %v", err)
	}
	manifestC2, err := ext4blk.ReplayDiffToUpper(ctx, upperC2, sharedImg.BaseManifest(), snapC2)
	if err != nil {
		_ = upperC2.Close(ctx)
		_ = dev.AbortSnapshot(snapC2)
		t.Fatalf("ReplayDiffToUpper C2: %v", err)
	}
	if err := upperC2.Close(ctx); err != nil {
		t.Fatalf("upperC2.Close: %v", err)
	}
	c2, err := env.store.Commit(ctx, vol.ID, vol.DefaultBranch, CommitOptions{
		ExpectedParent: c1Ready.ID,
		Message:        "c2 hot commit",
	})
	if err != nil {
		_ = dev.AbortSnapshot(snapC2)
		t.Fatalf("Commit C2: %v", err)
	}
	if err := dev.CommitSnapshot(snapC2); err != nil {
		t.Fatalf("CommitSnapshot C2: %v", err)
	}
	if c2.Status != CommitStatusProcessing {
		t.Fatalf("expected C2 to start as processing, got %s", c2.Status)
	}

	v3Path := filepath.Join(payloadDir, "app_v3.conf")
	v3Content := []byte("version=3\n")
	if err := os.WriteFile(v3Path, v3Content, 0o644); err != nil {
		t.Fatalf("WriteFile v3: %v", err)
	}
	applyDebugfsMutations(t, dev, []string{
		"rm /etc/app.conf",
		fmt.Sprintf("write %s /etc/app.conf", v3Path),
		"ea_set /etc/app.conf user.env staging",
		"ln /data/big.bin /moved_big.bin",
		"set_inode_field /data/big.bin links_count 3",
		"rm /data/big.bin",
	})

	snapC3, err := dev.Snapshot()
	if err != nil {
		t.Fatalf("Snapshot C3: %v", err)
	}
	upperC3, err := env.store.Upper(ctx, vol.ID, vol.DefaultBranch)
	if err != nil {
		t.Fatalf("Upper C3: %v", err)
	}
	_, err = ext4blk.ReplayDiffToUpper(ctx, upperC3, manifestC2, snapC3)
	if err != nil {
		_ = upperC3.Close(ctx)
		_ = dev.AbortSnapshot(snapC3)
		t.Fatalf("ReplayDiffToUpper C3: %v", err)
	}
	if err := upperC3.Close(ctx); err != nil {
		t.Fatalf("upperC3.Close: %v", err)
	}
	c3, err := env.store.Commit(ctx, vol.ID, vol.DefaultBranch, CommitOptions{
		ExpectedParent: c2.ID,
		Message:        "c3 consecutive hot commit",
	})
	if err != nil {
		_ = dev.AbortSnapshot(snapC3)
		t.Fatalf("Commit C3: %v", err)
	}
	if err := dev.CommitSnapshot(snapC3); err != nil {
		t.Fatalf("CommitSnapshot C3: %v", err)
	}

	c2Ready, err := env.store.WaitCommitReady(ctx, vol.ID, c2.ID)
	if err != nil {
		t.Fatalf("WaitCommitReady C2: %v", err)
	}
	c3Ready, err := env.store.WaitCommitReady(ctx, vol.ID, c3.ID)
	if err != nil {
		t.Fatalf("WaitCommitReady C3: %v", err)
	}

	gotV2, err := env.store.ReadFile(ctx, vol.ID, string(c2Ready.ID), "/etc/app.conf")
	if err != nil || !bytes.Equal(gotV2, v2Content) {
		t.Fatalf("C2 /etc/app.conf mismatch: got=%q err=%v", string(gotV2), err)
	}
	gotV3, err := env.store.ReadFile(ctx, vol.ID, string(c3Ready.ID), "/etc/app.conf")
	if err != nil || !bytes.Equal(gotV3, v3Content) {
		t.Fatalf("C3 /etc/app.conf mismatch: got=%q err=%v", string(gotV3), err)
	}
	gotUntouched, err := env.store.ReadFile(ctx, vol.ID, string(c3Ready.ID), "/untouched.bin")
	if err != nil || !bytes.Equal(gotUntouched, untouchedPayload) {
		t.Fatalf("C3 /untouched.bin mismatch: len=%d err=%v", len(gotUntouched), err)
	}
	gotBigHardlink, err := env.store.ReadFile(ctx, vol.ID, string(c3Ready.ID), "/data/big_hardlink.bin")
	if err != nil || !bytes.Equal(gotBigHardlink, bigContent) {
		t.Fatalf("C3 /data/big_hardlink.bin mismatch: len=%d err=%v", len(gotBigHardlink), err)
	}
	gotMovedBig, err := env.store.ReadFile(ctx, vol.ID, string(c3Ready.ID), "/moved_big.bin")
	if err != nil || !bytes.Equal(gotMovedBig, bigContent) {
		t.Fatalf("C3 /moved_big.bin mismatch: len=%d err=%v", len(gotMovedBig), err)
	}

	h1Attr, err := env.store.StatPath(ctx, vol.ID, string(c3Ready.ID), "/data/big_hardlink.bin")
	if err != nil {
		t.Fatalf("StatPath hardlink 1: %v", err)
	}
	h2Attr, err := env.store.StatPath(ctx, vol.ID, string(c3Ready.ID), "/moved_big.bin")
	if err != nil {
		t.Fatalf("StatPath hardlink 2: %v", err)
	}
	if h1Attr.Ino != h2Attr.Ino || h1Attr.Nlink != 2 {
		t.Fatalf("expected hardlinks to share inode with nlink=2, got ino1=%d ino2=%d nlink=%d", h1Attr.Ino, h2Attr.Ino, h1Attr.Nlink)
	}

	longLinkAttr, err := env.layers.ResolvePath(ctx, c3Ready.LayerID, "/data/long.link", false)
	if err != nil {
		t.Fatalf("ResolvePath long.link: %v", err)
	}
	gotLongTarget, err := env.layers.ReadLink(ctx, c3Ready.LayerID, longLinkAttr.Ino)
	if err != nil || gotLongTarget != longSymTarget {
		t.Fatalf("long symlink mismatch: got=%q want=%q err=%v", gotLongTarget, longSymTarget, err)
	}

	appC2Attr, err := env.layers.ResolvePath(ctx, c2Ready.LayerID, "/etc/app.conf", true)
	if err != nil {
		t.Fatalf("ResolvePath C2 app.conf: %v", err)
	}
	envXattr, err := env.layers.GetXattr(ctx, c2Ready.LayerID, appC2Attr.Ino, "user.env")
	if err != nil || string(envXattr) != "prod" {
		t.Fatalf("C2 xattr user.env mismatch: got=%q err=%v", string(envXattr), err)
	}
	ownerXattr, err := env.layers.GetXattr(ctx, c2Ready.LayerID, appC2Attr.Ino, "user.owner")
	if err != nil || string(ownerXattr) != "sandbox" {
		t.Fatalf("C2 xattr user.owner mismatch: got=%q err=%v", string(ownerXattr), err)
	}

	diffs, err := env.store.Diff(ctx, vol.ID, string(c1Ready.ID), string(c3Ready.ID), "/")
	if err != nil {
		t.Fatalf("volume.Diff C1->C3: %v", err)
	}
	diffMap := make(map[string]layer.DiffKind, len(diffs))
	for _, d := range diffs {
		diffMap[d.Path] = d.Kind
	}
	if diffMap["/etc/obsolete.txt"] != layer.DiffDeleted {
		t.Fatalf("expected /etc/obsolete.txt deleted, diff=%v", diffMap)
	}
	if diffMap["/etc/app.conf"] != layer.DiffModified {
		t.Fatalf("expected /etc/app.conf modified, diff=%v", diffMap)
	}
	if diffMap["/data/big_hardlink.bin"] != layer.DiffAdded {
		t.Fatalf("expected /data/big_hardlink.bin added, diff=%v", diffMap)
	}
	if diffMap["/moved_big.bin"] != layer.DiffAdded {
		t.Fatalf("expected /moved_big.bin added, diff=%v", diffMap)
	}
	if _, touched := diffMap["/untouched.bin"]; touched {
		t.Fatalf("expected /untouched.bin NOT in diff, got %v", diffMap["/untouched.bin"])
	}

	sharedImgC3, err := ic.Acquire(ctx, c3Ready.LayerID, func(ctx context.Context) (*ext4meta.Bundle, error) {
		return env.store.loadExt4Meta(ctx, c3Ready.LayerID)
	}, env.store)
	if err != nil {
		t.Fatalf("ImageCache.Acquire C3: %v", err)
	}
	defer sharedImgC3.Release()

	parsedC3, err := ext4blk.ReadFS(sharedImgC3)
	if err != nil {
		t.Fatalf("ReadFS C3: %v", err)
	}
	c3Bytes, err := parsedC3.ReadFile(parsedC3.ByPath["/moved_big.bin"])
	if err != nil || !bytes.Equal(c3Bytes, bigContent) {
		t.Fatalf("C3 reloaded ext4 /moved_big.bin mismatch: len=%d err=%v", len(c3Bytes), err)
	}
}

type countingExtentReader struct {
	inner      Store
	singleCnt  atomic.Int64
	batchCnt   atomic.Int64
	batchItems atomic.Int64
}

func (c *countingExtentReader) ReadExtent(ctx context.Context, ext layer.FileExtent, dst []byte, relOff int64) (int, error) {
	c.singleCnt.Add(1)
	return c.inner.ReadExtent(ctx, ext, dst, relOff)
}

func (c *countingExtentReader) ReadExtentBatch(ctx context.Context, reqs []layer.ExtentReadRequest) ([]layer.ExtentReadResult, error) {
	c.batchCnt.Add(1)
	c.batchItems.Add(int64(len(reqs)))
	return c.inner.ReadExtentBatch(ctx, reqs)
}

func TestCoWAndSharedImageReadCoalescing(t *testing.T) {
	env := newBlockTestEnv(t, 128<<20)
	ctx := context.Background()

	vol, initCommit, err := env.store.CreateVolume(ctx, CreateVolumeOptions{
		Name: "coalesce-img-vol",
		Kind: VolumeKindData,
	})
	if err != nil {
		t.Fatalf("CreateVolume: %v", err)
	}
	if _, err := env.store.WaitCommitReady(ctx, vol.ID, initCommit.ID); err != nil {
		t.Fatalf("WaitCommitReady(init): %v", err)
	}

	upper, err := env.store.Upper(ctx, vol.ID, vol.DefaultBranch)
	if err != nil {
		t.Fatalf("Upper: %v", err)
	}
	bigPayload := bytes.Repeat([]byte("0123456789abcdef"), 4096)
	bigAttr, err := upper.CreateFile(ctx, layer.RootIno, "big.bin", layer.CreateMeta{Mode: 0o644})
	if err != nil {
		t.Fatalf("CreateFile big.bin: %v", err)
	}
	if _, err := upper.WriteFile(ctx, bigAttr.Ino, bytes.NewReader(bigPayload)); err != nil {
		t.Fatalf("WriteFile big.bin: %v", err)
	}
	for i := range 4 {
		name := fmt.Sprintf("small_%d.txt", i)
		attr, err := upper.CreateFile(ctx, layer.RootIno, name, layer.CreateMeta{Mode: 0o644})
		if err != nil {
			t.Fatalf("CreateFile %s: %v", name, err)
		}
		content := bytes.Repeat([]byte{byte('a' + i)}, 2048)
		if _, err := upper.WriteFile(ctx, attr.Ino, bytes.NewReader(content)); err != nil {
			t.Fatalf("WriteFile %s: %v", name, err)
		}
	}
	if err := upper.Close(ctx); err != nil {
		t.Fatalf("upper.Close: %v", err)
	}

	commit, err := env.store.Commit(ctx, vol.ID, "main", CommitOptions{Message: "seed"})
	if err != nil {
		t.Fatalf("Commit: %v", err)
	}
	if _, err := env.store.WaitCommitReady(ctx, vol.ID, commit.ID); err != nil {
		t.Fatalf("WaitCommitReady: %v", err)
	}

	bundle, err := env.store.loadExt4Meta(ctx, commit.LayerID)
	if err != nil {
		t.Fatalf("loadExt4Meta: %v", err)
	}
	if len(bundle.DataRuns) < 2 {
		t.Fatalf("expected >= 2 DataRuns, got %d", len(bundle.DataRuns))
	}

	ic, err := ext4blk.NewImageCache(filepath.Join(t.TempDir(), "imgcache"), 4)
	if err != nil {
		t.Fatalf("NewImageCache: %v", err)
	}
	defer func() { _ = ic.Close() }()

	counter := &countingExtentReader{inner: env.store}
	img, err := ic.Acquire(ctx, commit.LayerID, func(ctx context.Context) (*ext4meta.Bundle, error) {
		return bundle, nil
	}, counter)
	if err != nil {
		t.Fatalf("Acquire: %v", err)
	}
	defer img.Release()

	dev, err := ext4blk.NewCoWDevice(img, t.TempDir(), "coalesce-cow", false)
	if err != nil {
		t.Fatalf("NewCoWDevice: %v", err)
	}
	defer func() { _ = dev.Close() }()

	bs := int64(bundle.BlockSize)
	var bigRun ext4meta.DataRun
	foundBig := false
	for _, r := range bundle.DataRuns {
		if r.BlockCount >= 8 {
			bigRun = r
			foundBig = true
			break
		}
	}
	if !foundBig {
		t.Fatalf("expected a multi-block DataRun for big.bin")
	}

	bigBuf := make([]byte, int(bigRun.BlockCount)*int(bs))
	if n, err := dev.ReadAt(bigBuf, int64(bigRun.StartLBA)*bs); err != nil || n != len(bigBuf) {
		t.Fatalf("CoWDevice.ReadAt(bigRun) = (%d, %v)", n, err)
	}
	if gotSingle, gotBatch := counter.singleCnt.Load(), counter.batchCnt.Load(); gotSingle != 1 || gotBatch != 0 {
		t.Fatalf("CoWDevice clean bigRun calls = (single=%d, batch=%d), want (1, 0)", gotSingle, gotBatch)
	}
	if !bytes.Equal(bigBuf[:bigRun.ValidBytes], bigPayload[:bigRun.ValidBytes]) {
		t.Fatalf("bigRun coalesced payload mismatch")
	}

	dirtyBlk := bytes.Repeat([]byte{0xee}, int(bs))
	dirtyOff := int64(bigRun.StartLBA+4) * bs
	if _, err := dev.WriteAt(dirtyBlk, dirtyOff); err != nil {
		t.Fatalf("WriteAt(middle dirty block): %v", err)
	}
	counter.singleCnt.Store(0)
	counter.batchCnt.Store(0)

	mixedBuf := make([]byte, len(bigBuf))
	if n, err := dev.ReadAt(mixedBuf, int64(bigRun.StartLBA)*bs); err != nil || n != len(mixedBuf) {
		t.Fatalf("CoWDevice.ReadAt(mixed bigRun) = (%d, %v)", n, err)
	}
	if gotSingle, gotBatch := counter.singleCnt.Load(), counter.batchCnt.Load(); gotSingle != 2 || gotBatch != 0 {
		t.Fatalf("CoWDevice mixed bigRun calls = (single=%d, batch=%d), want (2, 0)", gotSingle, gotBatch)
	}
	wantMixed := append([]byte(nil), bigBuf...)
	copy(wantMixed[4*bs:5*bs], dirtyBlk)
	if !bytes.Equal(mixedBuf, wantMixed) {
		t.Fatalf("CoWDevice mixed bigRun data mismatch")
	}

	counter.singleCnt.Store(0)
	counter.batchCnt.Store(0)
	counter.batchItems.Store(0)

	firstRun := bundle.DataRuns[0]
	lastRun := bundle.DataRuns[len(bundle.DataRuns)-1]
	spanStart := int64(firstRun.StartLBA) * bs
	spanEnd := int64(lastRun.StartLBA+lastRun.BlockCount) * bs
	spanBuf := make([]byte, spanEnd-spanStart)
	if n, err := img.ReadAt(spanBuf, spanStart); err != nil || n != len(spanBuf) {
		t.Fatalf("SharedImage.ReadAt(multi-run span) = (%d, %v)", n, err)
	}
	if gotBatch := counter.batchCnt.Load(); gotBatch != 1 {
		t.Fatalf("multi-run span batchCnt = %d, want 1", gotBatch)
	}
	if gotItems := counter.batchItems.Load(); gotItems < 2 {
		t.Fatalf("multi-run span batchItems = %d, want >= 2", gotItems)
	}
	for _, r := range bundle.DataRuns {
		runOff := int64(r.StartLBA)*bs - spanStart + int64(r.BlockOffset)
		wantRun := make([]byte, r.ValidBytes)
		if n, err := env.store.ReadExtent(ctx, r.Extent, wantRun, 0); err != nil || uint64(n) != r.ValidBytes {
			t.Fatalf("reference ReadExtent = (%d, %v)", n, err)
		}
		if !bytes.Equal(spanBuf[runOff:runOff+int64(r.ValidBytes)], wantRun) {
			t.Fatalf("multi-run span data mismatch for run StartLBA=%d", r.StartLBA)
		}
	}
}

func TestBlockMountCloseSuperblockOnlyUpdateClean(t *testing.T) {
	const diskSize = int64(128 << 20)
	env := newBlockTestEnv(t, diskSize)
	ctx := context.Background()

	vol, c0, err := env.store.CreateVolume(ctx, CreateVolumeOptions{
		Name: "blk-sb-housekeeping",
	})
	if err != nil {
		t.Fatalf("CreateVolume: %v", err)
	}
	waitCtx, waitCancel := context.WithTimeout(ctx, 15*time.Second)
	defer waitCancel()
	if _, err := env.store.WaitCommitReady(waitCtx, vol.ID, c0.ID); err != nil {
		t.Fatalf("WaitCommitReady(c0): %v", err)
	}

	bm, err := env.store.OpenBlockMount(ctx, AcquireMountOptions{
		VolumeID:   vol.ID,
		Branch:     "main",
		Mode:       MountModeRW,
		HolderKind: MountHolderSandbox,
		HolderID:   "sb-housekeeping",
		TTL:        30 * time.Second,
	})
	if err != nil {
		t.Fatalf("OpenBlockMount: %v", err)
	}

	writeSyntheticExt4ToBlockMount(t, bm, map[string][]byte{
		"hello.txt": []byte("hello"),
	})
	snap, err := bm.Snapshot()
	if err != nil {
		t.Fatalf("bm.Snapshot: %v", err)
	}
	c1, err := bm.Commit(ctx, snap, CommitOptions{Message: "c1"})
	if err != nil {
		t.Fatalf("bm.Commit: %v", err)
	}

	blk0 := make([]byte, ext4meta.BlockSize)
	if _, err := bm.ReadAt(blk0, 0); err != nil {
		t.Fatalf("bm.ReadAt(0): %v", err)
	}
	sbOff := ext4meta.SuperblockOffset
	binary.LittleEndian.PutUint32(blk0[sbOff+0x30:sbOff+0x34], uint32(time.Now().Unix()))
	binary.LittleEndian.PutUint16(blk0[sbOff+0x3A:sbOff+0x3C], 0)
	binary.LittleEndian.PutUint64(blk0[sbOff+0x178:sbOff+0x180], 42)
	binary.LittleEndian.PutUint32(blk0[sbOff+0x3FC:sbOff+0x400], 0xdeadbeef)
	if _, err := bm.WriteAt(blk0, 0); err != nil {
		t.Fatalf("bm.WriteAt(0): %v", err)
	}
	if err := bm.Flush(); err != nil {
		t.Fatalf("bm.Flush: %v", err)
	}

	if err := bm.Close(ctx); err != nil {
		t.Fatalf("bm.Close: %v", err)
	}

	deltaDir := env.store.branchDeltaDir(vol.ID, "main")
	if _, err := os.Stat(deltaDir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected clean Close to remove %s, stat err = %v", deltaDir, err)
	}
	br, err := env.store.GetBranch(ctx, vol.ID, "main")
	if err != nil || br.UpperDirty {
		t.Fatalf("branch after superblock-only Close = (%+v, %v), want UpperDirty=false", br, err)
	}

	if _, err := env.store.CreateBranch(ctx, vol.ID, "other", string(c1.ID)); err != nil {
		t.Fatalf("CreateBranch(other): %v", err)
	}
	env.mustWriteAndCommit(t, vol.ID, "other", "/from-other.txt", []byte("merged"), WritePathOptions{}, CommitOptions{Message: "other"})
	if _, err := env.store.Merge(ctx, vol.ID, "main", "other", MergeOptions{}); err != nil {
		t.Fatalf("Merge onto main after superblock-only Close failed: %v", err)
	}
	if got := env.mustReadFile(t, vol.ID, "main", "/from-other.txt"); got != "merged" {
		t.Fatalf("/from-other.txt = %q, want merged", got)
	}
}

func TestBlockMountIncrementalSubFileCommitStorage(t *testing.T) {
	const (
		diskSize = int64(128 << 20)
		bs       = int64(ext4meta.BlockSize)
		initSize = 16 << 20
	)
	env := newBlockTestEnv(t, diskSize)
	ctx := context.Background()

	objectsDiskBytes := func() int64 {
		t.Helper()
		var total int64
		err := filepath.WalkDir(env.objectsDir, func(path string, d fs.DirEntry, err error) error {
			if err != nil {
				if errors.Is(err, os.ErrNotExist) {
					return nil
				}
				return err
			}
			if d.IsDir() || !strings.HasSuffix(d.Name(), ".data") {
				return nil
			}
			fi, err := d.Info()
			if err != nil {
				return err
			}
			total += fi.Size()
			return nil
		})
		if err != nil {
			t.Fatalf("walk objectsDir: %v", err)
		}
		return total
	}

	layerDataObjects := func(layerID layer.LayerID) map[objectstore.ObjectKey]int64 {
		t.Helper()
		tree, err := env.layers.ExportTree(ctx, layerID)
		if err != nil {
			t.Fatalf("ExportTree(%s): %v", layerID, err)
		}
		objs := make(map[objectstore.ObjectKey]int64)
		for _, node := range tree {
			if node.Attr.Kind != layer.KindRegular {
				continue
			}
			for _, ext := range node.Extents {
				if _, seen := objs[ext.Key]; seen {
					continue
				}
				meta, err := env.objects.Stat(ctx, ext.Key)
				if err != nil {
					t.Fatalf("objects.Stat(%s): %v", ext.Key, err)
				}
				objs[ext.Key] = meta.Size
			}
		}
		return objs
	}

	newObjectBytes := func(prev, cur map[objectstore.ObjectKey]int64) int64 {
		var delta int64
		for k, sz := range cur {
			if _, existed := prev[k]; !existed {
				delta += sz
			}
		}
		return delta
	}

	vol, c0, err := env.store.CreateVolume(ctx, CreateVolumeOptions{
		Name: "blk-inc-storage",
	})
	if err != nil {
		t.Fatalf("CreateVolume: %v", err)
	}
	waitCtx, waitCancel := context.WithTimeout(ctx, 30*time.Second)
	defer waitCancel()
	if _, err := env.store.WaitCommitReady(waitCtx, vol.ID, c0.ID); err != nil {
		t.Fatalf("WaitCommitReady(c0): %v", err)
	}

	origData := make([]byte, initSize)
	for i := range origData {
		origData[i] = byte((i*31 + i/4096) & 0xFF)
	}
	upper0, err := env.store.Upper(ctx, vol.ID, "main")
	if err != nil {
		t.Fatalf("Upper(c1): %v", err)
	}
	bigAttr, err := upper0.CreateFile(ctx, layer.RootIno, "big.bin", layer.CreateMeta{Mode: 0o644})
	if err != nil {
		t.Fatalf("CreateFile(big.bin): %v", err)
	}
	if _, err := upper0.WriteFile(ctx, bigAttr.Ino, bytes.NewReader(origData)); err != nil {
		t.Fatalf("WriteFile(big.bin): %v", err)
	}
	if err := upper0.Close(ctx); err != nil {
		t.Fatalf("upper0.Close: %v", err)
	}
	c1, err := env.store.Commit(ctx, vol.ID, "main", CommitOptions{Message: "c1-16MiB"})
	if err != nil {
		t.Fatalf("Commit(c1): %v", err)
	}
	if _, err := env.store.WaitCommitReady(waitCtx, vol.ID, c1.ID); err != nil {
		t.Fatalf("WaitCommitReady(c1): %v", err)
	}

	bm, err := env.store.OpenBlockMount(ctx, AcquireMountOptions{
		VolumeID:   vol.ID,
		Branch:     "main",
		Mode:       MountModeRW,
		HolderKind: MountHolderSandbox,
		HolderID:   "sb-inc",
		TTL:        60 * time.Second,
	})
	if err != nil {
		t.Fatalf("OpenBlockMount: %v", err)
	}
	defer func() { _ = bm.Close(context.Background()) }()

	bundleC1, err := env.store.loadExt4Meta(ctx, c1.LayerID)
	if err != nil {
		t.Fatalf("loadExt4Meta(c1): %v", err)
	}
	var maxAllocatedLBA uint64
	for _, mb := range bundleC1.MetaBlocks {
		if mb.LBA > maxAllocatedLBA {
			maxAllocatedLBA = mb.LBA
		}
	}
	for _, dr := range bundleC1.DataRuns {
		if end := dr.StartLBA + dr.BlockCount - 1; end > maxAllocatedLBA {
			maxAllocatedLBA = end
		}
	}

	parsed1, err := ext4blk.ReadFS(bm)
	if err != nil {
		t.Fatalf("ReadFS(c1): %v", err)
	}
	bigParsed := parsed1.ByPath["/big.bin"]
	if bigParsed == nil || len(bigParsed.Leaves) != 1 || bigParsed.Leaves[0].Length != uint16(initSize/bs) {
		t.Fatalf("unexpected initial /big.bin parsed inode: %+v", bigParsed)
	}
	baseLeaf := bigParsed.Leaves[0]

	sbBuf := make([]byte, ext4meta.SuperblockSize)
	if _, err := bm.ReadAt(sbBuf, ext4meta.SuperblockOffset); err != nil {
		t.Fatalf("ReadAt(sb): %v", err)
	}
	sb, err := ext4meta.DecodeSuperblock(sbBuf)
	if err != nil {
		t.Fatalf("DecodeSuperblock: %v", err)
	}
	group := (bigParsed.Ext4Ino - 1) / sb.InodesPerGroup
	local := (bigParsed.Ext4Ino - 1) % sb.InodesPerGroup
	descSize := int(sb.DescSize)
	if descSize < ext4meta.GroupDescSize {
		descSize = ext4meta.GroupDescSize
	}
	gdBuf := make([]byte, ext4meta.GroupDescSize)
	gdOff := int64(uint64(sb.FirstDataBlock+1)*uint64(bs)) + int64(group)*int64(descSize)
	if _, err := bm.ReadAt(gdBuf, gdOff); err != nil {
		t.Fatalf("ReadAt(gd): %v", err)
	}
	gd, err := ext4meta.DecodeGroupDesc(gdBuf)
	if err != nil {
		t.Fatalf("DecodeGroupDesc: %v", err)
	}
	inodeOff := int64(uint64(gd.InodeTableLo)*uint64(bs)) + int64(local)*int64(sb.InodeSize)

	mutateBigInode := func(fn func(*ext4meta.RawInode)) {
		t.Helper()
		rawBuf := make([]byte, sb.InodeSize)
		if _, err := bm.ReadAt(rawBuf, inodeOff); err != nil {
			t.Fatalf("ReadAt(inode): %v", err)
		}
		raw, err := ext4meta.DecodeInode(rawBuf)
		if err != nil {
			t.Fatalf("DecodeInode: %v", err)
		}
		fn(&raw)
		encoded := make([]byte, sb.InodeSize)
		if err := ext4meta.EncodeInode(encoded, raw); err != nil {
			t.Fatalf("EncodeInode: %v", err)
		}
		if _, err := bm.WriteAt(encoded, inodeOff); err != nil {
			t.Fatalf("WriteAt(inode): %v", err)
		}
		if err := bm.Flush(); err != nil {
			t.Fatalf("bm.Flush: %v", err)
		}
	}

	commitAndWait := func(msg string) Commit {
		t.Helper()
		snap, err := bm.Snapshot()
		if err != nil {
			t.Fatalf("Snapshot(%s): %v", msg, err)
		}
		c, err := bm.Commit(ctx, snap, CommitOptions{Message: msg})
		if err != nil {
			_ = bm.AbortSnapshot(snap)
			t.Fatalf("Commit(%s): %v", msg, err)
		}
		if _, err := env.store.WaitCommitReady(waitCtx, vol.ID, c.ID); err != nil {
			t.Fatalf("WaitCommitReady(%s): %v", msg, err)
		}
		return c
	}

	c1Objs := layerDataObjects(c1.LayerID)
	diskC1 := objectsDiskBytes()
	model := slices.Clone(origData)

	const patchOff = 4 << 20
	patch4K := bytes.Repeat([]byte{0xA5, 0x5A, 0xC3, 0x3C}, int(bs/4))
	patchLBA := baseLeaf.PhysicalBlock + uint64(patchOff/bs)
	if _, err := bm.WriteAt(patch4K, int64(patchLBA)*bs); err != nil {
		t.Fatalf("WriteAt(4KiB patch): %v", err)
	}
	mutateBigInode(func(raw *ext4meta.RawInode) {
		raw.Mtime = raw.Mtime.Add(10 * time.Second)
		raw.Ctime = raw.Mtime
	})
	c2 := commitAndWait("c2-4KiB-overwrite")
	copy(model[patchOff:patchOff+bs], patch4K)
	modelC2 := slices.Clone(model)

	c2Objs := layerDataObjects(c2.LayerID)
	diskC2 := objectsDiskBytes()
	if gotNew := newObjectBytes(c1Objs, c2Objs); gotNew != bs {
		t.Fatalf("c2 new file data object bytes = %d, want %d (4 KiB)", gotNew, bs)
	}
	if diskDelta := diskC2 - diskC1; diskDelta >= 1<<20 {
		t.Fatalf("c2 physical objects/ disk delta = %d, want << 1 MiB", diskDelta)
	}
	if got, err := env.store.ReadFile(ctx, vol.ID, string(c2.ID), "/big.bin"); err != nil || !bytes.Equal(got, modelC2) {
		t.Fatalf("c2 /big.bin mismatch (len=%d err=%v)", len(got), err)
	}

	const appendSize = 1 << 20
	const appendBlocks = appendSize / bs
	appendData := make([]byte, appendSize)
	for i := range appendData {
		appendData[i] = byte((i*17 + 99) & 0xFF)
	}
	appendLBA := maxAllocatedLBA + 1
	if _, err := bm.WriteAt(appendData, int64(appendLBA)*bs); err != nil {
		t.Fatalf("WriteAt(1MiB append): %v", err)
	}
	mutateBigInode(func(raw *ext4meta.RawInode) {
		raw.Size = uint64(initSize + appendSize)
		raw.Blocks512 = uint64((initSize/bs + appendBlocks) * 8)
		raw.Mtime = raw.Mtime.Add(10 * time.Second)
		raw.Ctime = raw.Mtime
		clear(raw.Block[:])
		ext4meta.EncodeExtentHeader(raw.Block[0:ext4meta.ExtentHeaderSize], ext4meta.ExtentHeader{
			Magic:   ext4meta.ExtentMagic,
			Entries: 2,
			Max:     ext4meta.ExtentMaxEntriesInode,
			Depth:   0,
		})
		ext4meta.EncodeExtentLeaf(raw.Block[12:24], baseLeaf)
		ext4meta.EncodeExtentLeaf(raw.Block[24:36], ext4meta.ExtentLeaf{
			LogicalBlock:  uint32(initSize / bs),
			Length:        uint16(appendBlocks),
			PhysicalBlock: appendLBA,
		})
	})
	c3 := commitAndWait("c3-1MiB-append")
	model = append(model, appendData...)
	modelC3 := slices.Clone(model)

	c3Objs := layerDataObjects(c3.LayerID)
	diskC3 := objectsDiskBytes()
	if gotNew := newObjectBytes(c2Objs, c3Objs); gotNew != appendSize {
		t.Fatalf("c3 new file data object bytes = %d, want %d (1 MiB)", gotNew, appendSize)
	}
	if diskDelta := diskC3 - diskC2; diskDelta < appendSize || diskDelta >= appendSize+(512<<10) {
		t.Fatalf("c3 physical objects/ disk delta = %d, want ~1 MiB", diskDelta)
	}
	if got, err := env.store.ReadFile(ctx, vol.ID, string(c3.ID), "/big.bin"); err != nil || !bytes.Equal(got, modelC3) {
		t.Fatalf("c3 /big.bin mismatch (len=%d err=%v)", len(got), err)
	}

	mutateBigInode(func(raw *ext4meta.RawInode) {
		raw.Mtime = raw.Mtime.Add(10 * time.Second)
		raw.Ctime = raw.Mtime
	})
	c4 := commitAndWait("c4-mtime-only")

	c4Objs := layerDataObjects(c4.LayerID)
	if gotNew := newObjectBytes(c3Objs, c4Objs); gotNew != 0 {
		t.Fatalf("c4 mtime-only new file data object bytes = %d, want 0", gotNew)
	}
	if got, err := env.store.ReadFile(ctx, vol.ID, string(c4.ID), "/big.bin"); err != nil || !bytes.Equal(got, modelC3) {
		t.Fatalf("c4 /big.bin mismatch (len=%d err=%v)", len(got), err)
	}

	const shrinkSize = 8 << 20
	mutateBigInode(func(raw *ext4meta.RawInode) {
		raw.Size = uint64(shrinkSize)
		raw.Blocks512 = uint64((shrinkSize / bs) * 8)
		raw.Mtime = raw.Mtime.Add(10 * time.Second)
		raw.Ctime = raw.Mtime
		clear(raw.Block[:])
		ext4meta.EncodeExtentHeader(raw.Block[0:ext4meta.ExtentHeaderSize], ext4meta.ExtentHeader{
			Magic:   ext4meta.ExtentMagic,
			Entries: 1,
			Max:     ext4meta.ExtentMaxEntriesInode,
			Depth:   0,
		})
		ext4meta.EncodeExtentLeaf(raw.Block[12:24], ext4meta.ExtentLeaf{
			LogicalBlock:  0,
			Length:        uint16(shrinkSize / bs),
			PhysicalBlock: baseLeaf.PhysicalBlock,
		})
	})
	c5 := commitAndWait("c5-truncate-shrink")
	modelC5 := model[:shrinkSize]

	c5Objs := layerDataObjects(c5.LayerID)
	if gotNew := newObjectBytes(c4Objs, c5Objs); gotNew != 0 {
		t.Fatalf("c5 truncate-shrink new file data object bytes = %d, want 0", gotNew)
	}
	if got, err := env.store.ReadFile(ctx, vol.ID, string(c5.ID), "/big.bin"); err != nil || !bytes.Equal(got, modelC5) {
		t.Fatalf("c5 /big.bin mismatch (len=%d err=%v)", len(got), err)
	}

	if got, err := env.store.ReadFile(ctx, vol.ID, string(c1.ID), "/big.bin"); err != nil || !bytes.Equal(got, origData) {
		t.Fatalf("c1 /big.bin corrupted after incremental commits (len=%d err=%v)", len(got), err)
	}
	if got, err := env.store.ReadFile(ctx, vol.ID, string(c2.ID), "/big.bin"); err != nil || !bytes.Equal(got, modelC2) {
		t.Fatalf("c2 /big.bin corrupted after subsequent commits (len=%d err=%v)", len(got), err)
	}

	if err := bm.Close(ctx); err != nil {
		t.Fatalf("bm.Close: %v", err)
	}
}
