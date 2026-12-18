package ext4blk_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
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
	"github.com/starsrc/bowl/internal/volume"
	"github.com/starsrc/bowl/internal/volume/ext4blk"
)

var _ ext4blk.UpperWriter = (*volume.Upper)(nil)

type ext4TestEnv struct {
	pool    *pgxpool.Pool
	objects objectstore.Store
	layers  layer.Store
	tasks   task.Store
	cache   layercache.Store
	volumes volume.Store
	runner  *task.Runner
}

func setupExt4TestEnv(t *testing.T) *ext4TestEnv {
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

	cache, err := layercache.New(ctx, layercache.Options{
		DB:                  pool,
		Layers:              layers,
		Objects:             objects,
		DefaultExt4DiskSize: 128 << 20,
	})
	if err != nil {
		t.Fatalf("layercache.New: %v", err)
	}

	volumes, err := volume.New(ctx, volume.Options{
		DB:                    pool,
		Layers:                layers,
		Tasks:                 tasks,
		DefaultVolumeMaxBytes: 128 << 20,
	})
	if err != nil {
		t.Fatalf("volume.New: %v", err)
	}
	t.Cleanup(func() { _ = volumes.Close() })

	runner, err := task.NewRunner(task.RunnerOptions{
		DB:           pool,
		WorkerID:     "ext4blk-test-worker",
		Concurrency:  2,
		PollInterval: 20 * time.Millisecond,
		LeaseTTL:     10 * time.Second,
	})
	if err != nil {
		t.Fatalf("task.NewRunner: %v", err)
	}
	if err := layercache.RegisterTaskHandlers(runner, cache, volume.NewCommitStatusAdapter(volumes)); err != nil {
		t.Fatalf("layercache.RegisterTaskHandlers: %v", err)
	}
	if err := volume.RegisterTaskHandlers(runner, layers, cache); err != nil {
		t.Fatalf("volume.RegisterTaskHandlers: %v", err)
	}
	if err := runner.Start(ctx); err != nil {
		t.Fatalf("runner.Start: %v", err)
	}
	t.Cleanup(func() {
		stopCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = runner.Stop(stopCtx)
	})

	return &ext4TestEnv{
		pool:    pool,
		objects: objects,
		layers:  layers,
		tasks:   tasks,
		cache:   cache,
		volumes: volumes,
		runner:  runner,
	}
}

func TestImageCacheSingleflightAndLRU(t *testing.T) {
	ctx := context.Background()
	cacheDir := filepath.Join(t.TempDir(), "imgcache")
	ic, err := ext4blk.NewImageCache(cacheDir, 2)
	if err != nil {
		t.Fatalf("NewImageCache: %v", err)
	}
	defer ic.Close()

	makeBundle := func(tag byte) *ext4meta.Bundle {
		inodes := []layer.ExportedInode{
			{
				Attr: layer.Attr{
					Ino:   layer.RootIno,
					Kind:  layer.KindDir,
					Mode:  0o755,
					Nlink: 2,
					Ctime: time.Unix(1700000000, 0).UTC(),
					Mtime: time.Unix(1700000000, 0).UTC(),
					Atime: time.Unix(1700000000, 0).UTC(),
				},
				ParentIno: layer.RootIno,
				Entries:   []layer.DirEntry{{Name: fmt.Sprintf("f-%d", tag), Ino: 2, Kind: layer.KindRegular}},
			},
			{
				Attr: layer.Attr{
					Ino:   2,
					Kind:  layer.KindRegular,
					Mode:  0o644,
					Nlink: 1,
					Size:  0,
					Ctime: time.Unix(1700000000, 0).UTC(),
					Mtime: time.Unix(1700000000, 0).UTC(),
					Atime: time.Unix(1700000000, 0).UTC(),
				},
				ParentIno: layer.RootIno,
			},
		}
		b, err := ext4meta.SynthesizeBundle(inodes, 128<<20)
		if err != nil {
			t.Fatalf("SynthesizeBundle: %v", err)
		}
		return b
	}

	var loadCalls atomic.Int32
	gate := make(chan struct{})
	id1, _ := layer.GenerateLayerID()
	loader := func(ctx context.Context) (*ext4meta.Bundle, error) {
		loadCalls.Add(1)
		<-gate
		return makeBundle(1), nil
	}

	const workers = 8
	var wg sync.WaitGroup
	imgs := make([]*ext4blk.SharedImage, workers)
	errs := make([]error, workers)
	for i := range workers {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			imgs[idx], errs[idx] = ic.Acquire(ctx, id1, loader, nil)
		}(i)
	}
	time.Sleep(30 * time.Millisecond)
	close(gate)
	wg.Wait()

	if got := loadCalls.Load(); got != 1 {
		t.Fatalf("expected 1 singleflight load call, got %d", got)
	}
	for i := range workers {
		if errs[i] != nil {
			t.Fatalf("worker %d Acquire failed: %v", i, errs[i])
		}
		if imgs[i].Size() != 128<<20 {
			t.Fatalf("unexpected size %d", imgs[i].Size())
		}
		sbBuf := make([]byte, ext4meta.SuperblockSize)
		if _, err := imgs[i].ReadAt(sbBuf, ext4meta.SuperblockOffset); err != nil {
			t.Fatalf("ReadAt superblock: %v", err)
		}
		sb, err := ext4meta.DecodeSuperblock(sbBuf)
		if err != nil || sb.Magic != ext4meta.SuperMagic {
			t.Fatalf("invalid superblock: %v", err)
		}
		if err := imgs[i].Release(); err != nil {
			t.Fatalf("Release: %v", err)
		}
		if err := imgs[i].Release(); err != nil {
			t.Fatalf("idempotent Release: %v", err)
		}
	}

	id2, _ := layer.GenerateLayerID()
	id3, _ := layer.GenerateLayerID()
	img2, err := ic.Acquire(ctx, id2, func(context.Context) (*ext4meta.Bundle, error) { return makeBundle(2), nil }, nil)
	if err != nil {
		t.Fatalf("Acquire id2: %v", err)
	}
	_ = img2.Release()

	img3, err := ic.Acquire(ctx, id3, func(context.Context) (*ext4meta.Bundle, error) { return makeBundle(3), nil }, nil)
	if err != nil {
		t.Fatalf("Acquire id3: %v", err)
	}
	_ = img3.Release()

	total, idle := ic.Stats()
	if total != 2 || idle != 2 {
		t.Fatalf("expected LRU cap 2 (total=%d, idle=%d)", total, idle)
	}

	entries, err := os.ReadDir(cacheDir)
	if err != nil {
		t.Fatalf("ReadDir: %v", err)
	}
	if len(entries) != 2 {
		t.Fatalf("expected 2 .meta files on disk after eviction, got %d", len(entries))
	}

	if err := ic.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	entries, err = os.ReadDir(cacheDir)
	if err != nil {
		t.Fatalf("ReadDir after close: %v", err)
	}
	if len(entries) != 0 {
		t.Fatalf("expected 0 .meta files after Close, got %d", len(entries))
	}
}

func makeEmptyBaseImage(t *testing.T, ic *ext4blk.ImageCache) *ext4blk.SharedImage {
	t.Helper()
	baseBundle, err := ext4meta.SynthesizeBundle([]layer.ExportedInode{
		{
			Attr: layer.Attr{
				Ino:   layer.RootIno,
				Kind:  layer.KindDir,
				Mode:  0o755,
				Nlink: 2,
				Ctime: time.Unix(1700000000, 0).UTC(),
				Mtime: time.Unix(1700000000, 0).UTC(),
				Atime: time.Unix(1700000000, 0).UTC(),
			},
			ParentIno: layer.RootIno,
		},
	}, 128<<20)
	if err != nil {
		t.Fatalf("SynthesizeBundle: %v", err)
	}
	id, _ := layer.GenerateLayerID()
	img, err := ic.Acquire(context.Background(), id, func(context.Context) (*ext4meta.Bundle, error) {
		return baseBundle, nil
	}, nil)
	if err != nil {
		t.Fatalf("Acquire: %v", err)
	}
	return img
}

func TestCoWDeviceWriteDiscardSnapshotCommitAbort(t *testing.T) {
	ic, err := ext4blk.NewImageCache(t.TempDir(), 4)
	if err != nil {
		t.Fatalf("NewImageCache: %v", err)
	}
	defer ic.Close()

	img := makeEmptyBaseImage(t, ic)
	defer img.Release()

	roDev, err := ext4blk.NewCoWDevice(img, "", "ro-dev", true)
	if err != nil {
		t.Fatalf("NewCoWDevice ro: %v", err)
	}
	if _, err := roDev.WriteAt([]byte("x"), 0); !errors.Is(err, ext4blk.ErrReadOnly) {
		t.Fatalf("expected ErrReadOnly on WriteAt, got %v", err)
	}
	if err := roDev.Discard(0, 4096); !errors.Is(err, ext4blk.ErrReadOnly) {
		t.Fatalf("expected ErrReadOnly on Discard, got %v", err)
	}
	if _, err := roDev.Snapshot(); !errors.Is(err, ext4blk.ErrReadOnly) {
		t.Fatalf("expected ErrReadOnly on Snapshot, got %v", err)
	}
	if err := roDev.Detach(); !errors.Is(err, ext4blk.ErrReadOnly) {
		t.Fatalf("expected ErrReadOnly on Detach, got %v", err)
	}
	_ = roDev.Close()

	workDir := filepath.Join(t.TempDir(), "cow")
	dev, err := ext4blk.NewCoWDevice(img, workDir, "rw-dev", false)
	if err != nil {
		t.Fatalf("NewCoWDevice rw: %v", err)
	}
	defer dev.Close()

	blk10 := bytes.Repeat([]byte{0xAA}, 4096)
	blk11 := bytes.Repeat([]byte{0xBB}, 4096)
	if _, err := dev.WriteAt(blk10, 10*4096); err != nil {
		t.Fatalf("WriteAt blk10: %v", err)
	}
	if _, err := dev.WriteAt(blk11, 11*4096); err != nil {
		t.Fatalf("WriteAt blk11: %v", err)
	}
	if _, err := dev.WriteAt([]byte("hello"), 10*4096+17); err != nil {
		t.Fatalf("partial WriteAt: %v", err)
	}
	if err := dev.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}

	snap1, err := dev.Snapshot()
	if err != nil {
		t.Fatalf("Snapshot 1: %v", err)
	}

	if _, err := dev.WriteAt(bytes.Repeat([]byte{0xCC}, 4096), 10*4096); err != nil {
		t.Fatalf("post-snapshot WriteAt: %v", err)
	}
	if err := dev.Discard(11*4096, 4096); err != nil {
		t.Fatalf("Discard blk11: %v", err)
	}

	gotSnap10 := make([]byte, 4096)
	if _, err := snap1.ReadAt(gotSnap10, 10*4096); err != nil {
		t.Fatalf("snap1 ReadAt blk10: %v", err)
	}
	if string(gotSnap10[17:22]) != "hello" || gotSnap10[0] != 0xAA {
		t.Fatalf("snap1 blk10 polluted by post-snapshot write")
	}
	gotSnap11 := make([]byte, 4096)
	if _, err := snap1.ReadAt(gotSnap11, 11*4096); err != nil {
		t.Fatalf("snap1 ReadAt blk11: %v", err)
	}
	if !bytes.Equal(gotSnap11, blk11) {
		t.Fatalf("snap1 blk11 polluted by post-snapshot discard")
	}

	if err := dev.CommitSnapshot(snap1); err != nil {
		t.Fatalf("CommitSnapshot: %v", err)
	}

	gotLive11 := make([]byte, 4096)
	if _, err := dev.ReadAt(gotLive11, 11*4096); err != nil {
		t.Fatalf("dev ReadAt blk11: %v", err)
	}
	if !bytes.Equal(gotLive11, make([]byte, 4096)) {
		t.Fatalf("expected discarded blk11 to read zeros")
	}

	if _, err := dev.WriteAt(bytes.Repeat([]byte{0xDD}, 4096), 12*4096); err != nil {
		t.Fatalf("WriteAt blk12: %v", err)
	}
	snap2, err := dev.Snapshot()
	if err != nil {
		t.Fatalf("Snapshot 2: %v", err)
	}
	if _, err := dev.WriteAt(bytes.Repeat([]byte{0xEE}, 4096), 10*4096); err != nil {
		t.Fatalf("WriteAt blk10 after snap2: %v", err)
	}
	if err := dev.AbortSnapshot(snap2); err != nil {
		t.Fatalf("AbortSnapshot: %v", err)
	}

	gotLive10 := make([]byte, 4096)
	gotLive12 := make([]byte, 4096)
	_, _ = dev.ReadAt(gotLive10, 10*4096)
	_, _ = dev.ReadAt(gotLive12, 12*4096)
	if gotLive10[0] != 0xEE {
		t.Fatalf("AbortSnapshot overwrote newer active write on blk10: got 0x%02x", gotLive10[0])
	}
	if gotLive12[0] != 0xDD {
		t.Fatalf("AbortSnapshot lost uncommitted write on blk12: got 0x%02x", gotLive12[0])
	}

	if err := dev.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	remFiles, _ := os.ReadDir(workDir)
	if len(remFiles) != 0 {
		t.Fatalf("expected 0 delta files after Close, got %d", len(remFiles))
	}
}

func TestCoWDeviceDetachAndOpenPersistence(t *testing.T) {
	ic, err := ext4blk.NewImageCache(t.TempDir(), 4)
	if err != nil {
		t.Fatalf("NewImageCache: %v", err)
	}
	defer ic.Close()

	img := makeEmptyBaseImage(t, ic)
	defer img.Release()

	missingDir := filepath.Join(t.TempDir(), "does-not-exist")
	roMissing, err := ext4blk.OpenCoWDevice(img, missingDir, "ro-missing", true)
	if err != nil {
		t.Fatalf("OpenCoWDevice(RO, missingDir): %v", err)
	}
	if roMissing.HasUncommittedDelta() {
		t.Fatalf("expected HasUncommittedDelta=false on empty RO device")
	}
	if err := roMissing.Close(); err != nil {
		t.Fatalf("Close roMissing: %v", err)
	}
	if _, err := os.Stat(missingDir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("RO OpenCoWDevice should not create missing workDir, stat err=%v", err)
	}

	workDir := filepath.Join(t.TempDir(), "branch-delta")
	dev1, err := ext4blk.OpenCoWDevice(img, workDir, "dev-1", false)
	if err != nil {
		t.Fatalf("OpenCoWDevice rw 1: %v", err)
	}
	if dev1.HasUncommittedDelta() {
		t.Fatalf("expected HasUncommittedDelta=false initially")
	}
	blk20 := bytes.Repeat([]byte{0x21}, 4096)
	blk21 := bytes.Repeat([]byte{0x22}, 4096)
	if _, err := dev1.WriteAt(blk20, 20*4096); err != nil {
		t.Fatalf("WriteAt blk20: %v", err)
	}
	if _, err := dev1.WriteAt(blk21, 21*4096); err != nil {
		t.Fatalf("WriteAt blk21: %v", err)
	}
	if !dev1.HasUncommittedDelta() {
		t.Fatalf("expected HasUncommittedDelta=true after WriteAt")
	}
	if err := dev1.Detach(); err != nil {
		t.Fatalf("Detach 1: %v", err)
	}
	if err := dev1.Close(); err != nil {
		t.Fatalf("Close after Detach 1: %v", err)
	}
	for _, name := range []string{"active.delta", "active.idx"} {
		if _, err := os.Stat(filepath.Join(workDir, name)); err != nil {
			t.Fatalf("expected %s to exist after Detach: %v", name, err)
		}
	}

	roDev, err := ext4blk.OpenCoWDevice(img, workDir, "dev-ro", true)
	if err != nil {
		t.Fatalf("OpenCoWDevice ro: %v", err)
	}
	got20 := make([]byte, 4096)
	if _, err := roDev.ReadAt(got20, 20*4096); err != nil {
		t.Fatalf("ro ReadAt blk20: %v", err)
	}
	if !bytes.Equal(got20, blk20) {
		t.Fatalf("ro ReadAt blk20 mismatch")
	}
	if _, err := roDev.WriteAt([]byte("nope"), 0); !errors.Is(err, ext4blk.ErrReadOnly) {
		t.Fatalf("expected ErrReadOnly on ro WriteAt, got %v", err)
	}
	if err := roDev.Close(); err != nil {
		t.Fatalf("ro Close: %v", err)
	}
	for _, name := range []string{"active.delta", "active.idx"} {
		if _, err := os.Stat(filepath.Join(workDir, name)); err != nil {
			t.Fatalf("RO Close must not delete %s: %v", name, err)
		}
	}

	dev2, err := ext4blk.OpenCoWDevice(img, workDir, "dev-2", false)
	if err != nil {
		t.Fatalf("OpenCoWDevice rw 2: %v", err)
	}
	if !dev2.HasUncommittedDelta() {
		t.Fatalf("expected HasUncommittedDelta=true after loading active.idx")
	}
	snap, err := dev2.Snapshot()
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	if !dev2.HasUncommittedDelta() {
		t.Fatalf("expected HasUncommittedDelta=true while frozen snapshot has dirty slots")
	}
	if err := dev2.CommitSnapshot(snap); err != nil {
		t.Fatalf("CommitSnapshot: %v", err)
	}
	if dev2.HasUncommittedDelta() {
		t.Fatalf("expected HasUncommittedDelta=false after CommitSnapshot with empty active")
	}

	blk20New := bytes.Repeat([]byte{0x99}, 4096)
	if _, err := dev2.WriteAt(blk20New, 20*4096); err != nil {
		t.Fatalf("WriteAt blk20New: %v", err)
	}
	if err := dev2.Discard(21*4096, 4096); err != nil {
		t.Fatalf("Discard blk21: %v", err)
	}
	blk22 := bytes.Repeat([]byte{0x44}, 4096)
	if _, err := dev2.WriteAt(blk22, 22*4096); err != nil {
		t.Fatalf("WriteAt blk22: %v", err)
	}
	if err := dev2.Detach(); err != nil {
		t.Fatalf("Detach 2: %v", err)
	}

	for _, name := range []string{"committed.delta", "committed.idx", "active.delta", "active.idx"} {
		if _, err := os.Stat(filepath.Join(workDir, name)); err != nil {
			t.Fatalf("expected %s after Detach 2: %v", name, err)
		}
	}

	dev3, err := ext4blk.OpenCoWDevice(img, workDir, "dev-3", false)
	if err != nil {
		t.Fatalf("OpenCoWDevice rw 3: %v", err)
	}
	got20 = make([]byte, 4096)
	got21 := make([]byte, 4096)
	got22 := make([]byte, 4096)
	_, _ = dev3.ReadAt(got20, 20*4096)
	_, _ = dev3.ReadAt(got21, 21*4096)
	_, _ = dev3.ReadAt(got22, 22*4096)
	if !bytes.Equal(got20, blk20New) {
		t.Fatalf("reopened blk20 should reflect active override")
	}
	if !bytes.Equal(got21, make([]byte, 4096)) {
		t.Fatalf("reopened blk21 should reflect active discard over committed")
	}
	if !bytes.Equal(got22, blk22) {
		t.Fatalf("reopened blk22 mismatch")
	}

	if err := dev3.Close(); err != nil {
		t.Fatalf("Close dev3: %v", err)
	}
	rem, err := os.ReadDir(workDir)
	if err != nil {
		t.Fatalf("ReadDir workDir: %v", err)
	}
	if len(rem) != 0 {
		t.Fatalf("expected 0 files after RW Close, got %d", len(rem))
	}

	dev4, err := ext4blk.OpenCoWDevice(img, workDir, "dev-4", false)
	if err != nil {
		t.Fatalf("OpenCoWDevice rw 4: %v", err)
	}
	if err := dev4.Discard(0, 4096); err != nil {
		t.Fatalf("Discard blk0: %v", err)
	}
	if err := dev4.Detach(); err != nil {
		t.Fatalf("Detach 4: %v", err)
	}
	if _, err := os.Stat(filepath.Join(workDir, "active.delta")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("discard-only active should not leave active.delta, stat err=%v", err)
	}
	dev5, err := ext4blk.OpenCoWDevice(img, workDir, "dev-5", true)
	if err != nil {
		t.Fatalf("OpenCoWDevice ro discard-only: %v", err)
	}
	got0 := make([]byte, 4096)
	if _, err := dev5.ReadAt(got0, 0); err != nil {
		t.Fatalf("ReadAt discarded blk0: %v", err)
	}
	if !bytes.Equal(got0, make([]byte, 4096)) {
		t.Fatalf("expected discarded blk0 to read all zeros")
	}
	_ = dev5.Close()

	if err := os.WriteFile(filepath.Join(workDir, "active.idx"), []byte("bad"), 0o644); err != nil {
		t.Fatalf("WriteFile corrupt idx: %v", err)
	}
	if _, err := ext4blk.OpenCoWDevice(img, workDir, "dev-bad", true); !errors.Is(err, ext4blk.ErrInvalidFormat) {
		t.Fatalf("expected ErrInvalidFormat on corrupt idx, got %v", err)
	}
}

func TestReadFSValidationAndUnwrittenExtents(t *testing.T) {
	inodes := []layer.ExportedInode{
		{
			Attr: layer.Attr{
				Ino:   layer.RootIno,
				Kind:  layer.KindDir,
				Mode:  0o755,
				Nlink: 2,
				Ctime: time.Unix(1700000000, 0).UTC(),
				Mtime: time.Unix(1700000000, 0).UTC(),
				Atime: time.Unix(1700000000, 0).UTC(),
			},
			ParentIno: layer.RootIno,
			Entries: []layer.DirEntry{
				{Name: "bad", Ino: 2, Kind: layer.KindRegular},
				{Name: "lnk", Ino: 3, Kind: layer.KindSymlink},
			},
		},
		{
			Attr: layer.Attr{
				Ino:   2,
				Kind:  layer.KindRegular,
				Mode:  0o644,
				Nlink: 1,
				Size:  4096,
				Ctime: time.Unix(1700000000, 0).UTC(),
				Mtime: time.Unix(1700000000, 0).UTC(),
				Atime: time.Unix(1700000000, 0).UTC(),
			},
			ParentIno: layer.RootIno,
		},
		{
			Attr: layer.Attr{
				Ino:   3,
				Kind:  layer.KindSymlink,
				Mode:  0o777,
				Nlink: 1,
				Ctime: time.Unix(1700000000, 0).UTC(),
				Mtime: time.Unix(1700000000, 0).UTC(),
				Atime: time.Unix(1700000000, 0).UTC(),
			},
			ParentIno:     layer.RootIno,
			SymlinkTarget: "ok-target",
		},
	}
	bundle, err := ext4meta.SynthesizeBundle(inodes, 128<<20)
	if err != nil {
		t.Fatalf("SynthesizeBundle: %v", err)
	}

	raw := make([]byte, 8<<20)
	for _, mb := range bundle.MetaBlocks {
		off := int(mb.LBA) * ext4meta.BlockSize
		if off+ext4meta.BlockSize <= len(raw) {
			copy(raw[off:off+ext4meta.BlockSize], mb.Data)
		}
	}

	nonUTF8Name := slices.Clone(raw)
	idx := bytes.Index(nonUTF8Name, []byte("bad"))
	if idx < 0 {
		t.Fatalf("could not locate directory entry 'bad'")
	}
	nonUTF8Name[idx] = 0xFF
	if _, err := ext4blk.ReadFS(bytes.NewReader(nonUTF8Name)); !errors.Is(err, ext4blk.ErrInvalidInput) {
		t.Fatalf("expected ErrInvalidInput for non-UTF-8 entry name, got %v", err)
	}

	nonUTF8Sym := slices.Clone(raw)
	symIdx := bytes.Index(nonUTF8Sym, []byte("ok-target"))
	if symIdx < 0 {
		t.Fatalf("could not locate symlink target")
	}
	nonUTF8Sym[symIdx] = 0xFE
	if _, err := ext4blk.ReadFS(bytes.NewReader(nonUTF8Sym)); !errors.Is(err, ext4blk.ErrInvalidInput) {
		t.Fatalf("expected ErrInvalidInput for non-UTF-8 symlink target, got %v", err)
	}

	unwrittenImg := slices.Clone(raw)
	sb, _ := ext4meta.DecodeSuperblock(unwrittenImg[ext4meta.SuperblockOffset : ext4meta.SuperblockOffset+ext4meta.SuperblockSize])
	gd, _ := ext4meta.DecodeGroupDesc(unwrittenImg[ext4meta.BlockSize : ext4meta.BlockSize+ext4meta.GroupDescSize])
	fileExt4Ino := bundle.BaseManifest.ByPath()["/bad"].Ext4Ino
	local := (fileExt4Ino - 1) % sb.InodesPerGroup
	inoOff := int(gd.InodeTableLo)*ext4meta.BlockSize + int(local)*int(sb.InodeSize)
	parsedIno, _ := ext4meta.DecodeInode(unwrittenImg[inoOff : inoOff+int(sb.InodeSize)])
	const dataLBA = 1500
	copy(unwrittenImg[dataLBA*ext4meta.BlockSize:(dataLBA+1)*ext4meta.BlockSize], bytes.Repeat([]byte{0xAB}, ext4meta.BlockSize))
	ext4meta.EncodeExtentHeader(parsedIno.Block[0:12], ext4meta.ExtentHeader{
		Magic:   ext4meta.ExtentMagic,
		Entries: 1,
		Max:     ext4meta.ExtentMaxEntriesInode,
		Depth:   0,
	})
	ext4meta.EncodeExtentLeaf(parsedIno.Block[12:24], ext4meta.ExtentLeaf{
		LogicalBlock:  0,
		Length:        1,
		Unwritten:     true,
		PhysicalBlock: dataLBA,
	})
	if err := ext4meta.EncodeInode(unwrittenImg[inoOff:inoOff+int(sb.InodeSize)], parsedIno); err != nil {
		t.Fatalf("EncodeInode: %v", err)
	}
	_ = binary.LittleEndian
	fs, err := ext4blk.ReadFS(bytes.NewReader(unwrittenImg))
	if err != nil {
		t.Fatalf("ReadFS unwritten: %v", err)
	}
	got, err := fs.ReadFile(fs.ByPath["/bad"])
	if err != nil {
		t.Fatalf("ReadFile unwritten: %v", err)
	}
	if !bytes.Equal(got, make([]byte, 4096)) {
		t.Fatalf("expected unwritten extent to read all zeros")
	}
}

type mockUpperWriter struct {
	maxBytes  int64
	maxFiles  int64
	usedBytes int64
	usedFiles int64
	nextIno   layer.Ino
	mutations int
}

func (m *mockUpperWriter) QuotaLimits() (int64, int64)  { return m.maxBytes, m.maxFiles }
func (m *mockUpperWriter) CurrentUsage() (int64, int64) { return m.usedBytes, m.usedFiles }

func (m *mockUpperWriter) alloc(kind layer.Kind) layer.Attr {
	m.mutations++
	if m.nextIno < 2 {
		m.nextIno = 2
	}
	ino := m.nextIno
	m.nextIno++
	return layer.Attr{Ino: ino, Kind: kind}
}

func (m *mockUpperWriter) CreateFile(_ context.Context, _ layer.Ino, _ string, _ layer.CreateMeta) (layer.Attr, error) {
	return m.alloc(layer.KindRegular), nil
}
func (m *mockUpperWriter) Mkdir(_ context.Context, _ layer.Ino, _ string, _ layer.CreateMeta) (layer.Attr, error) {
	return m.alloc(layer.KindDir), nil
}
func (m *mockUpperWriter) Symlink(_ context.Context, _ layer.Ino, _, _ string, _ layer.CreateMeta) (layer.Attr, error) {
	return m.alloc(layer.KindSymlink), nil
}
func (m *mockUpperWriter) Mknod(_ context.Context, _ layer.Ino, _ string, kind layer.Kind, _ layer.CreateMeta) (layer.Attr, error) {
	return m.alloc(kind), nil
}
func (m *mockUpperWriter) Link(_ context.Context, _ layer.Ino, _ string, targetIno layer.Ino) (layer.Attr, error) {
	m.mutations++
	return layer.Attr{Ino: targetIno}, nil
}
func (m *mockUpperWriter) Unlink(_ context.Context, _ layer.Ino, _ string) error {
	m.mutations++
	return nil
}
func (m *mockUpperWriter) Rmdir(_ context.Context, _ layer.Ino, _ string) error {
	m.mutations++
	return nil
}
func (m *mockUpperWriter) Rename(_ context.Context, _ layer.Ino, _ string, _ layer.Ino, _ string) error {
	m.mutations++
	return nil
}
func (m *mockUpperWriter) WriteFilesBatch(_ context.Context, _ []layer.FileDataWrite) error {
	m.mutations++
	return nil
}
func (m *mockUpperWriter) SetAttr(_ context.Context, ino layer.Ino, _ layer.SetAttrInput) (layer.Attr, error) {
	m.mutations++
	return layer.Attr{Ino: ino}, nil
}
func (m *mockUpperWriter) SetXattr(_ context.Context, _ layer.Ino, _ string, _ []byte) error {
	m.mutations++
	return nil
}
func (m *mockUpperWriter) RemoveXattr(_ context.Context, _ layer.Ino, _ string) error {
	m.mutations++
	return nil
}

func TestReplayDiffToUpperQuotaPreCheck(t *testing.T) {
	ctx := context.Background()
	now := time.Unix(1700000000, 0).UTC()

	inodes := []layer.ExportedInode{
		{
			Attr: layer.Attr{
				Ino: layer.RootIno, Kind: layer.KindDir, Mode: 0o755, Nlink: 2,
				Ctime: now, Mtime: now, Atime: now,
			},
			ParentIno: layer.RootIno,
			Entries: []layer.DirEntry{
				{Name: "a.bin", Ino: 2, Kind: layer.KindRegular},
				{Name: "b.bin", Ino: 3, Kind: layer.KindRegular},
			},
		},
		{
			Attr: layer.Attr{
				Ino: 2, Kind: layer.KindRegular, Mode: 0o644, Nlink: 1, Size: 2048,
				Ctime: now, Mtime: now, Atime: now,
			},
			ParentIno: layer.RootIno,
		},
		{
			Attr: layer.Attr{
				Ino: 3, Kind: layer.KindRegular, Mode: 0o644, Nlink: 1, Size: 1024,
				Ctime: now, Mtime: now, Atime: now,
			},
			ParentIno: layer.RootIno,
		},
	}
	bundle, err := ext4meta.SynthesizeBundle(inodes, 128<<20)
	if err != nil {
		t.Fatalf("SynthesizeBundle: %v", err)
	}

	ic, err := ext4blk.NewImageCache(t.TempDir(), 2)
	if err != nil {
		t.Fatalf("NewImageCache: %v", err)
	}
	defer ic.Close()

	id, _ := layer.GenerateLayerID()
	img, err := ic.Acquire(ctx, id, func(context.Context) (*ext4meta.Bundle, error) { return bundle, nil }, nil)
	if err != nil {
		t.Fatalf("Acquire: %v", err)
	}
	defer img.Release()

	dev, err := ext4blk.NewCoWDevice(img, t.TempDir(), "quota-dev", false)
	if err != nil {
		t.Fatalf("NewCoWDevice: %v", err)
	}
	defer dev.Close()

	snap, err := dev.Snapshot()
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	defer dev.AbortSnapshot(snap)

	emptyPrev := &ext4meta.BaseManifest{
		Entries: []ext4meta.ManifestEntry{
			{
				Ext4Ino:  ext4meta.RootIno,
				LayerIno: layer.RootIno,
				Attr:     layer.Attr{Ino: layer.RootIno, Kind: layer.KindDir},
			},
		},
	}

	uFiles := &mockUpperWriter{maxFiles: 2, usedFiles: 1}
	if _, err := ext4blk.ReplayDiffToUpper(ctx, uFiles, emptyPrev, snap); !errors.Is(err, ext4blk.ErrQuotaExceeded) {
		t.Fatalf("expected ErrQuotaExceeded on MaxFiles, got %v", err)
	}
	if uFiles.mutations != 0 {
		t.Fatalf("expected 0 mutations on upper after MaxFiles pre-check failure, got %d", uFiles.mutations)
	}

	uBytes := &mockUpperWriter{maxBytes: 4000, usedBytes: 1000}
	if _, err := ext4blk.ReplayDiffToUpper(ctx, uBytes, emptyPrev, snap); !errors.Is(err, ext4blk.ErrQuotaExceeded) {
		t.Fatalf("expected ErrQuotaExceeded on MaxBytes, got %v", err)
	}
	if uBytes.mutations != 0 {
		t.Fatalf("expected 0 mutations on upper after MaxBytes pre-check failure, got %d", uBytes.mutations)
	}

	uOK := &mockUpperWriter{maxBytes: 4096, maxFiles: 5, usedBytes: 1000, usedFiles: 1}
	manifest, err := ext4blk.ReplayDiffToUpper(ctx, uOK, emptyPrev, snap)
	if err != nil {
		t.Fatalf("expected ReplayDiffToUpper within quota to succeed, got %v", err)
	}
	if uOK.mutations == 0 {
		t.Fatalf("expected mutations on upper when within quota")
	}
	if manifest == nil || len(manifest.Entries) != 3 {
		t.Fatalf("expected 3 manifest entries (root + 2 files), got %v", manifest)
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
	env := setupExt4TestEnv(t)
	ctx := context.Background()

	vol, initCommit, err := env.volumes.CreateVolume(ctx, volume.CreateVolumeOptions{
		Name: "ext4blk-e2e",
		Kind: volume.VolumeKindData,
	})
	if err != nil {
		t.Fatalf("CreateVolume: %v", err)
	}
	if _, err := env.volumes.WaitCommitReady(ctx, vol.ID, initCommit.ID); err != nil {
		t.Fatalf("WaitCommitReady init: %v", err)
	}

	upper0, err := env.volumes.Upper(ctx, vol.ID, vol.DefaultBranch)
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

	c1, err := env.volumes.Commit(ctx, vol.ID, vol.DefaultBranch, volume.CommitOptions{
		ExpectedParent: initCommit.ID,
		Message:        "c1 base",
	})
	if err != nil {
		t.Fatalf("Commit c1: %v", err)
	}
	c1Ready, err := env.volumes.WaitCommitReady(ctx, vol.ID, c1.ID)
	if err != nil {
		t.Fatalf("WaitCommitReady c1: %v", err)
	}

	ic, err := ext4blk.NewImageCache(filepath.Join(t.TempDir(), "imgcache"), 4)
	if err != nil {
		t.Fatalf("NewImageCache: %v", err)
	}
	defer ic.Close()

	sharedImg, err := ic.Acquire(ctx, c1Ready.LayerID, func(ctx context.Context) (*ext4meta.Bundle, error) {
		return env.cache.LoadExt4Meta(ctx, c1Ready.LayerID)
	}, env.volumes)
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
	upperC2, err := env.volumes.Upper(ctx, vol.ID, vol.DefaultBranch)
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
	c2, err := env.volumes.Commit(ctx, vol.ID, vol.DefaultBranch, volume.CommitOptions{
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
	if c2.Status != volume.CommitStatusProcessing {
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
	upperC3, err := env.volumes.Upper(ctx, vol.ID, vol.DefaultBranch)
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
	c3, err := env.volumes.Commit(ctx, vol.ID, vol.DefaultBranch, volume.CommitOptions{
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

	c2Ready, err := env.volumes.WaitCommitReady(ctx, vol.ID, c2.ID)
	if err != nil {
		t.Fatalf("WaitCommitReady C2: %v", err)
	}
	c3Ready, err := env.volumes.WaitCommitReady(ctx, vol.ID, c3.ID)
	if err != nil {
		t.Fatalf("WaitCommitReady C3: %v", err)
	}

	gotV2, err := env.volumes.ReadFile(ctx, vol.ID, string(c2Ready.ID), "/etc/app.conf")
	if err != nil || !bytes.Equal(gotV2, v2Content) {
		t.Fatalf("C2 /etc/app.conf mismatch: got=%q err=%v", string(gotV2), err)
	}
	gotV3, err := env.volumes.ReadFile(ctx, vol.ID, string(c3Ready.ID), "/etc/app.conf")
	if err != nil || !bytes.Equal(gotV3, v3Content) {
		t.Fatalf("C3 /etc/app.conf mismatch: got=%q err=%v", string(gotV3), err)
	}
	gotUntouched, err := env.volumes.ReadFile(ctx, vol.ID, string(c3Ready.ID), "/untouched.bin")
	if err != nil || !bytes.Equal(gotUntouched, untouchedPayload) {
		t.Fatalf("C3 /untouched.bin mismatch: len=%d err=%v", len(gotUntouched), err)
	}
	gotBigHardlink, err := env.volumes.ReadFile(ctx, vol.ID, string(c3Ready.ID), "/data/big_hardlink.bin")
	if err != nil || !bytes.Equal(gotBigHardlink, bigContent) {
		t.Fatalf("C3 /data/big_hardlink.bin mismatch: len=%d err=%v", len(gotBigHardlink), err)
	}
	gotMovedBig, err := env.volumes.ReadFile(ctx, vol.ID, string(c3Ready.ID), "/moved_big.bin")
	if err != nil || !bytes.Equal(gotMovedBig, bigContent) {
		t.Fatalf("C3 /moved_big.bin mismatch: len=%d err=%v", len(gotMovedBig), err)
	}

	h1Attr, err := env.volumes.StatPath(ctx, vol.ID, string(c3Ready.ID), "/data/big_hardlink.bin")
	if err != nil {
		t.Fatalf("StatPath hardlink 1: %v", err)
	}
	h2Attr, err := env.volumes.StatPath(ctx, vol.ID, string(c3Ready.ID), "/moved_big.bin")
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

	diffs, err := env.volumes.Diff(ctx, vol.ID, string(c1Ready.ID), string(c3Ready.ID), "/")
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
		return env.cache.LoadExt4Meta(ctx, c3Ready.LayerID)
	}, env.volumes)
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
	inner      volume.Store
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
	env := setupExt4TestEnv(t)
	ctx := context.Background()

	vol, initCommit, err := env.volumes.CreateVolume(ctx, volume.CreateVolumeOptions{
		Name: "coalesce-img-vol",
		Kind: volume.VolumeKindData,
	})
	if err != nil {
		t.Fatalf("CreateVolume: %v", err)
	}
	if _, err := env.volumes.WaitCommitReady(ctx, vol.ID, initCommit.ID); err != nil {
		t.Fatalf("WaitCommitReady(init): %v", err)
	}

	upper, err := env.volumes.Upper(ctx, vol.ID, vol.DefaultBranch)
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

	commit, err := env.volumes.Commit(ctx, vol.ID, "main", volume.CommitOptions{Message: "seed"})
	if err != nil {
		t.Fatalf("Commit: %v", err)
	}
	if _, err := env.volumes.WaitCommitReady(ctx, vol.ID, commit.ID); err != nil {
		t.Fatalf("WaitCommitReady: %v", err)
	}

	bundle, err := env.cache.LoadExt4Meta(ctx, commit.LayerID)
	if err != nil {
		t.Fatalf("LoadExt4Meta: %v", err)
	}
	if len(bundle.DataRuns) < 2 {
		t.Fatalf("expected >= 2 DataRuns, got %d", len(bundle.DataRuns))
	}

	ic, err := ext4blk.NewImageCache(filepath.Join(t.TempDir(), "imgcache"), 4)
	if err != nil {
		t.Fatalf("NewImageCache: %v", err)
	}
	defer func() { _ = ic.Close() }()

	counter := &countingExtentReader{inner: env.volumes}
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
		if n, err := env.volumes.ReadExtent(ctx, r.Extent, wantRun, 0); err != nil || uint64(n) != r.ValidBytes {
			t.Fatalf("reference ReadExtent = (%d, %v)", n, err)
		}
		if !bytes.Equal(spanBuf[runOff:runOff+int64(r.ValidBytes)], wantRun) {
			t.Fatalf("multi-run span data mismatch for run StartLBA=%d", r.StartLBA)
		}
	}
}
