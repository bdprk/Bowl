package ext4blk_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/starsrc/bowl/internal/layer"
	"github.com/starsrc/bowl/internal/objectstore"
	"github.com/starsrc/bowl/internal/volume/ext4blk"
	"github.com/starsrc/bowl/internal/volume/ext4meta"
)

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

func TestCoWDeviceConcurrent64StripesRace(t *testing.T) {
	ic, err := ext4blk.NewImageCache(t.TempDir(), 4)
	if err != nil {
		t.Fatalf("NewImageCache: %v", err)
	}
	defer ic.Close()

	img := makeEmptyBaseImage(t, ic)
	defer img.Release()

	dev, err := ext4blk.NewCoWDevice(img, t.TempDir(), "race-dev", false)
	if err != nil {
		t.Fatalf("NewCoWDevice: %v", err)
	}
	defer dev.Close()

	const (
		numWorkers   = 16
		rmwSlotBytes = 64
		rmwSharedLBA = 50
		stripeBlocks = 64
		stripeBytes  = stripeBlocks * 4096
		iters        = 40
	)

	var (
		wg      sync.WaitGroup
		errOnce sync.Once
		first   error
		stopCh  = make(chan struct{})
	)
	recordErr := func(err error) {
		if err != nil {
			errOnce.Do(func() { first = err })
		}
	}

	for w := range numWorkers {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			sliceOff := int64(rmwSharedLBA*4096 + workerID*rmwSlotBytes)
			for it := range iters {
				tag := byte((workerID*17 + it + 1) & 0xFF)
				if tag == 0 {
					tag = 1
				}
				buf := bytes.Repeat([]byte{tag}, rmwSlotBytes)
				if _, err := dev.WriteAt(buf, sliceOff); err != nil {
					recordErr(fmt.Errorf("rmw worker %d iter %d write: %w", workerID, it, err))
					return
				}
				got := make([]byte, rmwSlotBytes)
				if _, err := dev.ReadAt(got, sliceOff); err != nil {
					recordErr(fmt.Errorf("rmw worker %d iter %d read: %w", workerID, it, err))
					return
				}
				if !bytes.Equal(got, buf) {
					recordErr(fmt.Errorf("rmw worker %d iter %d lost update: got[0]=%d want=%d", workerID, it, got[0], tag))
					return
				}
			}
		}(w)
	}

	for w := range numWorkers {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			baseOff := int64(4+workerID*3) * stripeBytes
			spanLen := 2*stripeBytes + 4096
			writeBuf := make([]byte, spanLen)
			readBuf := make([]byte, spanLen)
			for it := range iters {
				tag := byte((workerID*13 + it*7 + 3) & 0xFF)
				for i := range writeBuf {
					writeBuf[i] = tag ^ byte(i/4096)
				}
				if _, err := dev.WriteAt(writeBuf, baseOff); err != nil {
					recordErr(fmt.Errorf("stripe worker %d write: %w", workerID, err))
					return
				}
				if _, err := dev.ReadAt(readBuf, baseOff); err != nil {
					recordErr(fmt.Errorf("stripe worker %d read: %w", workerID, err))
					return
				}
				if !bytes.Equal(readBuf, writeBuf) {
					recordErr(fmt.Errorf("stripe worker %d iter %d read mismatch", workerID, it))
					return
				}
				if err := dev.Discard(baseOff+100, 512); err != nil {
					recordErr(fmt.Errorf("stripe worker %d partial discard: %w", workerID, err))
					return
				}
				if err := dev.Discard(baseOff+int64(spanLen)-4096, 4096); err != nil {
					recordErr(fmt.Errorf("stripe worker %d full discard: %w", workerID, err))
					return
				}
			}
		}(w)
	}

	var bgWG sync.WaitGroup
	bgWG.Add(1)
	go func() {
		defer bgWG.Done()
		for {
			select {
			case <-stopCh:
				return
			default:
				if err := dev.Flush(); err != nil {
					recordErr(fmt.Errorf("flush: %w", err))
					return
				}
				time.Sleep(time.Millisecond)
			}
		}
	}()

	bgWG.Add(1)
	go func() {
		defer bgWG.Done()
		snapBuf := make([]byte, 8192)
		for i := 0; ; i++ {
			select {
			case <-stopCh:
				return
			default:
				snap, err := dev.Snapshot()
				if err != nil {
					recordErr(fmt.Errorf("snapshot: %w", err))
					return
				}
				_, err = snap.ReadAt(snapBuf, int64(rmwSharedLBA)*4096)
				if err != nil {
					recordErr(fmt.Errorf("snap read: %w", err))
					_ = dev.AbortSnapshot(snap)
					return
				}
				_ = snap.IsRangeDirty(rmwSharedLBA, 4)
				if err := dev.Flush(); err != nil {
					recordErr(fmt.Errorf("flush with frozen: %w", err))
					_ = dev.AbortSnapshot(snap)
					return
				}
				if i%2 == 0 {
					if err := dev.CommitSnapshot(snap); err != nil {
						recordErr(fmt.Errorf("commit snapshot: %w", err))
						return
					}
				} else {
					if err := dev.AbortSnapshot(snap); err != nil {
						recordErr(fmt.Errorf("abort snapshot: %w", err))
						return
					}
				}
				time.Sleep(2 * time.Millisecond)
			}
		}
	}()

	wg.Wait()
	close(stopCh)
	bgWG.Wait()

	if first != nil {
		t.Fatalf("concurrent stress failed: %v", first)
	}

	finalBlk := make([]byte, 4096)
	if _, err := dev.ReadAt(finalBlk, int64(rmwSharedLBA)*4096); err != nil {
		t.Fatalf("final ReadAt rmwSharedLBA: %v", err)
	}
	for w := range numWorkers {
		wantTag := byte((w*17 + (iters - 1) + 1) & 0xFF)
		if wantTag == 0 {
			wantTag = 1
		}
		gotSlice := finalBlk[w*rmwSlotBytes : (w+1)*rmwSlotBytes]
		if !bytes.Equal(gotSlice, bytes.Repeat([]byte{wantTag}, rmwSlotBytes)) {
			t.Fatalf("final RMW verification failed for worker %d: got[0]=%d want=%d", w, gotSlice[0], wantTag)
		}
	}
}

func TestCoWDeviceDirectIOOptionsAndBounce(t *testing.T) {
	ic, err := ext4blk.NewImageCache(t.TempDir(), 4)
	if err != nil {
		t.Fatalf("NewImageCache: %v", err)
	}
	defer ic.Close()

	img := makeEmptyBaseImage(t, ic)
	defer img.Release()

	workDir := filepath.Join(t.TempDir(), "cow-dio")
	dev, err := ext4blk.NewCoWDeviceWithOptions(img, workDir, "dio-dev", false, ext4blk.CoWDeviceOptions{DirectIO: true})
	if err != nil {
		t.Fatalf("NewCoWDeviceWithOptions: %v", err)
	}

	const bigSize = (1 << 20) + 16384
	rawWrite := make([]byte, bigSize+31)
	unalignedWrite := rawWrite[13 : 13+bigSize]
	for i := range unalignedWrite {
		unalignedWrite[i] = byte((i*29 + 5) & 0xFF)
	}
	if _, err := dev.WriteAt(unalignedWrite, 64*4096); err != nil {
		t.Fatalf("WriteAt directIO unaligned >1MiB: %v", err)
	}

	if _, err := dev.WriteAt([]byte("directio-rmw"), 64*4096+77); err != nil {
		t.Fatalf("WriteAt directIO partial: %v", err)
	}
	copy(unalignedWrite[77:77+len("directio-rmw")], "directio-rmw")

	rawRead := make([]byte, bigSize+31)
	unalignedRead := rawRead[7 : 7+bigSize]
	if _, err := dev.ReadAt(unalignedRead, 64*4096); err != nil {
		t.Fatalf("ReadAt directIO unaligned >1MiB: %v", err)
	}
	if !bytes.Equal(unalignedRead, unalignedWrite) {
		t.Fatalf("directIO unaligned read mismatch")
	}

	snap, err := dev.Snapshot()
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	if err := dev.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	if err := dev.CommitSnapshot(snap); err != nil {
		t.Fatalf("CommitSnapshot: %v", err)
	}
	if err := dev.Detach(); err != nil {
		t.Fatalf("Detach: %v", err)
	}

	reopened, err := ext4blk.OpenCoWDeviceWithOptions(img, workDir, "dio-reopen", false, ext4blk.CoWDeviceOptions{DirectIO: true})
	if err != nil {
		t.Fatalf("OpenCoWDeviceWithOptions: %v", err)
	}
	defer reopened.Close()

	checkBuf := make([]byte, bigSize)
	if _, err := reopened.ReadAt(checkBuf, 64*4096); err != nil {
		t.Fatalf("reopened ReadAt: %v", err)
	}
	if !bytes.Equal(checkBuf, unalignedWrite) {
		t.Fatalf("reopened directIO content mismatch")
	}
}

type mapExtentReader struct {
	objs map[objectstore.ObjectKey][]byte
}

func (m mapExtentReader) ReadExtent(_ context.Context, ext layer.FileExtent, dst []byte, relOff int64) (int, error) {
	raw, ok := m.objs[ext.Key]
	if !ok {
		return 0, fmt.Errorf("missing object %s", ext.Key)
	}
	start := ext.ObjectOffset + relOff
	end := min(start+int64(len(dst)), ext.ObjectOffset+ext.Length)
	n := copy(dst, raw[start:end])
	return n, nil
}

func TestSharedImageOnDemandHoleZeroing(t *testing.T) {
	now := time.Unix(1700000000, 0).UTC()
	key1 := objectstore.ObjectKey("01900000-0000-7000-8000-000000000011")
	key2 := objectstore.ObjectKey("01900000-0000-7000-8000-000000000012")
	objs := map[objectstore.ObjectKey][]byte{
		key1: bytes.Repeat([]byte("ABCD"), 2048),
		key2: []byte("0123456789abcdefghij"),
	}

	inodes := []layer.ExportedInode{
		{
			Attr: layer.Attr{
				Ino: layer.RootIno, Kind: layer.KindDir, Mode: 0o755, Nlink: 2,
				Ctime: now, Mtime: now, Atime: now,
			},
			ParentIno: layer.RootIno,
			Entries: []layer.DirEntry{
				{Name: "full.bin", Ino: 2, Kind: layer.KindRegular},
				{Name: "gapped.bin", Ino: 3, Kind: layer.KindRegular},
			},
		},
		{
			Attr: layer.Attr{
				Ino: 2, Kind: layer.KindRegular, Mode: 0o644, Nlink: 1, Size: 8192,
				Ctime: now, Mtime: now, Atime: now,
			},
			ParentIno: layer.RootIno,
			Extents: []layer.FileExtent{
				{FileOffset: 0, Length: 8192, Key: key1, ObjectOffset: 0},
			},
		},
		{
			Attr: layer.Attr{
				Ino: 3, Kind: layer.KindRegular, Mode: 0o644, Nlink: 1, Size: 3000,
				Ctime: now, Mtime: now, Atime: now,
			},
			ParentIno: layer.RootIno,
			Extents: []layer.FileExtent{
				{FileOffset: 100, Length: 5, Key: key2, ObjectOffset: 0},
				{FileOffset: 2000, Length: 10, Key: key2, ObjectOffset: 10},
			},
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
	img, err := ic.Acquire(context.Background(), id, func(context.Context) (*ext4meta.Bundle, error) {
		return bundle, nil
	}, mapExtentReader{objs: objs})
	if err != nil {
		t.Fatalf("Acquire: %v", err)
	}
	defer img.Release()

	holeBuf := bytes.Repeat([]byte{0xFF}, 16384)
	if _, err := img.ReadAt(holeBuf, 64<<20); err != nil {
		t.Fatalf("ReadAt hole: %v", err)
	}
	if !bytes.Equal(holeBuf, make([]byte, len(holeBuf))) {
		t.Fatalf("unallocated hole region was not zeroed")
	}

	var gappedLBA uint64
	for _, dr := range bundle.DataRuns {
		if dr.Extent.Key == key2 {
			gappedLBA = dr.StartLBA
			break
		}
	}
	if gappedLBA == 0 {
		t.Fatalf("failed to find DataRun for gapped.bin")
	}
	gappedBuf := bytes.Repeat([]byte{0xFF}, 4096)
	if _, err := img.ReadAt(gappedBuf, int64(gappedLBA)*4096); err != nil {
		t.Fatalf("ReadAt gapped block: %v", err)
	}
	wantGapped := make([]byte, 4096)
	copy(wantGapped[100:105], "01234")
	copy(wantGapped[2000:2010], "abcdefghij")
	if !bytes.Equal(gappedBuf, wantGapped) {
		t.Fatalf("gapped subblock zeroing mismatch")
	}

	var fullLBA uint64
	for _, dr := range bundle.DataRuns {
		if dr.Extent.Key == key1 {
			fullLBA = dr.StartLBA
			break
		}
	}
	fullBuf := bytes.Repeat([]byte{0xFF}, 8192)
	if _, err := img.ReadAt(fullBuf, int64(fullLBA)*4096); err != nil {
		t.Fatalf("ReadAt full.bin: %v", err)
	}
	if !bytes.Equal(fullBuf, objs[key1]) {
		t.Fatalf("full.bin read mismatch")
	}
}

func TestDirIndexHTreeReadFSAndReplayDiffToUpper(t *testing.T) {
	ctx := context.Background()
	now := time.Unix(1700000000, 0).UTC()

	inodes := []layer.ExportedInode{
		{
			Attr: layer.Attr{
				Ino: layer.RootIno, Kind: layer.KindDir, Mode: 0o755, Nlink: 3,
				Ctime: now, Mtime: now, Atime: now,
			},
			ParentIno: layer.RootIno,
			Entries: []layer.DirEntry{
				{Name: "htree", Ino: 2, Kind: layer.KindDir},
			},
		},
		{
			Attr: layer.Attr{
				Ino: 2, Kind: layer.KindDir, Mode: 0o755, Nlink: 2,
				Ctime: now, Mtime: now, Atime: now,
			},
			ParentIno: layer.RootIno,
			Entries: []layer.DirEntry{
				{Name: "a.txt", Ino: 3, Kind: layer.KindRegular},
				{Name: "b.txt", Ino: 4, Kind: layer.KindRegular},
			},
		},
		{
			Attr: layer.Attr{
				Ino: 3, Kind: layer.KindRegular, Mode: 0o644, Nlink: 1, Size: 0,
				Ctime: now, Mtime: now, Atime: now,
			},
			ParentIno: 2,
		},
		{
			Attr: layer.Attr{
				Ino: 4, Kind: layer.KindRegular, Mode: 0o644, Nlink: 1, Size: 0,
				Ctime: now, Mtime: now, Atime: now,
			},
			ParentIno: 2,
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

	dev, err := ext4blk.NewCoWDevice(img, t.TempDir(), "htree-dev", false)
	if err != nil {
		t.Fatalf("NewCoWDevice: %v", err)
	}
	defer dev.Close()

	sbBuf := make([]byte, ext4meta.SuperblockSize)
	if _, err := dev.ReadAt(sbBuf, ext4meta.SuperblockOffset); err != nil {
		t.Fatalf("ReadAt superblock: %v", err)
	}
	sb, err := ext4meta.DecodeSuperblock(sbBuf)
	if err != nil {
		t.Fatalf("DecodeSuperblock: %v", err)
	}
	if sb.FeatureCompat&ext4meta.FeatureCompatDirIndex == 0 {
		t.Fatalf("expected FeatureCompatDirIndex (0x%x) to be set in superblock, got 0x%x", ext4meta.FeatureCompatDirIndex, sb.FeatureCompat)
	}

	gdBuf := make([]byte, ext4meta.GroupDescSize)
	if _, err := dev.ReadAt(gdBuf, ext4meta.BlockSize); err != nil {
		t.Fatalf("ReadAt GDT: %v", err)
	}
	gd, err := ext4meta.DecodeGroupDesc(gdBuf)
	if err != nil {
		t.Fatalf("DecodeGroupDesc: %v", err)
	}

	byPath := bundle.BaseManifest.ByPath()
	htreeExt4Ino := byPath["/htree"].Ext4Ino
	aExt4Ino := byPath["/htree/a.txt"].Ext4Ino
	bExt4Ino := byPath["/htree/b.txt"].Ext4Ino

	const (
		dxRootLBA = 3000
		dxNodeLBA = 3001
		leafLBA   = 3002
	)

	dxRoot := make([]byte, ext4meta.BlockSize)
	binary.LittleEndian.PutUint32(dxRoot[0:4], htreeExt4Ino)
	binary.LittleEndian.PutUint16(dxRoot[4:6], 12)
	dxRoot[6] = 1
	dxRoot[7] = ext4meta.FTDir
	dxRoot[8] = '.'
	binary.LittleEndian.PutUint32(dxRoot[12:16], ext4meta.RootIno)
	binary.LittleEndian.PutUint16(dxRoot[16:18], ext4meta.BlockSize-12)
	dxRoot[18] = 2
	dxRoot[19] = ext4meta.FTDir
	copy(dxRoot[20:22], "..")
	dxRoot[28] = 1
	dxRoot[29] = 8
	dxRoot[30] = 1
	binary.LittleEndian.PutUint16(dxRoot[32:34], 508)
	binary.LittleEndian.PutUint16(dxRoot[34:36], 2)
	binary.LittleEndian.PutUint32(dxRoot[36:40], 1)

	dxNode := make([]byte, ext4meta.BlockSize)
	binary.LittleEndian.PutUint32(dxNode[0:4], 0)
	binary.LittleEndian.PutUint16(dxNode[4:6], ext4meta.BlockSize)
	binary.LittleEndian.PutUint16(dxNode[8:10], 510)
	binary.LittleEndian.PutUint16(dxNode[10:12], 2)
	binary.LittleEndian.PutUint32(dxNode[12:16], 2)
	binary.LittleEndian.PutUint32(dxNode[16:20], 0x12345678)
	binary.LittleEndian.PutUint32(dxNode[20:24], 2)

	leafBlk := make([]byte, ext4meta.BlockSize)
	binary.LittleEndian.PutUint32(leafBlk[0:4], aExt4Ino)
	binary.LittleEndian.PutUint16(leafBlk[4:6], 16)
	leafBlk[6] = 5
	leafBlk[7] = ext4meta.FTRegFile
	copy(leafBlk[8:13], "a.txt")
	binary.LittleEndian.PutUint32(leafBlk[16:20], bExt4Ino)
	binary.LittleEndian.PutUint16(leafBlk[20:22], ext4meta.BlockSize-16)
	leafBlk[22] = 5
	leafBlk[23] = ext4meta.FTRegFile
	copy(leafBlk[24:29], "b.txt")

	if _, err := dev.WriteAt(dxRoot, dxRootLBA*ext4meta.BlockSize); err != nil {
		t.Fatalf("WriteAt dxRoot: %v", err)
	}
	if _, err := dev.WriteAt(dxNode, dxNodeLBA*ext4meta.BlockSize); err != nil {
		t.Fatalf("WriteAt dxNode: %v", err)
	}
	if _, err := dev.WriteAt(leafBlk, leafLBA*ext4meta.BlockSize); err != nil {
		t.Fatalf("WriteAt leafBlk: %v", err)
	}

	local := (htreeExt4Ino - 1) % sb.InodesPerGroup
	inoOff := int64(gd.InodeTableLo)*ext4meta.BlockSize + int64(local)*int64(sb.InodeSize)
	inoRaw := make([]byte, sb.InodeSize)
	if _, err := dev.ReadAt(inoRaw, inoOff); err != nil {
		t.Fatalf("ReadAt htree inode: %v", err)
	}
	parsedIno, err := ext4meta.DecodeInode(inoRaw)
	if err != nil {
		t.Fatalf("DecodeInode: %v", err)
	}
	parsedIno.Flags |= ext4meta.InodeFlagIndex | ext4meta.InodeFlagExtents
	parsedIno.Size = 3 * ext4meta.BlockSize
	parsedIno.Blocks512 = 3 * (ext4meta.BlockSize / 512)
	clear(parsedIno.Block[:])
	ext4meta.EncodeExtentHeader(parsedIno.Block[0:12], ext4meta.ExtentHeader{
		Magic:   ext4meta.ExtentMagic,
		Entries: 1,
		Max:     ext4meta.ExtentMaxEntriesInode,
		Depth:   0,
	})
	ext4meta.EncodeExtentLeaf(parsedIno.Block[12:24], ext4meta.ExtentLeaf{
		LogicalBlock:  0,
		Length:        3,
		PhysicalBlock: dxRootLBA,
	})
	if err := ext4meta.EncodeInode(inoRaw, parsedIno); err != nil {
		t.Fatalf("EncodeInode: %v", err)
	}
	if _, err := dev.WriteAt(inoRaw, inoOff); err != nil {
		t.Fatalf("WriteAt htree inode: %v", err)
	}

	snap, err := dev.Snapshot()
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	defer dev.AbortSnapshot(snap)

	parsedFS, err := ext4blk.ReadFS(snap)
	if err != nil {
		t.Fatalf("ReadFS on HTree dir failed: %v", err)
	}
	if parsedFS.ByPath["/htree/a.txt"] == nil || parsedFS.ByPath["/htree/b.txt"] == nil {
		t.Fatalf("ReadFS missed HTree leaf entries: %v", parsedFS.ByPath)
	}

	emptyPrev := &ext4meta.BaseManifest{
		Entries: []ext4meta.ManifestEntry{
			{
				Ext4Ino:  ext4meta.RootIno,
				LayerIno: layer.RootIno,
				Attr:     layer.Attr{Ino: layer.RootIno, Kind: layer.KindDir},
			},
		},
	}
	u := &mockUpperWriter{maxBytes: 1 << 20, maxFiles: 100}
	nextManifest, err := ext4blk.ReplayDiffToUpper(ctx, u, emptyPrev, snap)
	if err != nil {
		t.Fatalf("ReplayDiffToUpper on HTree dir failed: %v", err)
	}
	nextByPath := nextManifest.ByPath()
	if nextByPath["/htree"] == nil || nextByPath["/htree/a.txt"] == nil || nextByPath["/htree/b.txt"] == nil {
		t.Fatalf("ReplayDiffToUpper missed HTree entries: %v", nextByPath)
	}
}
