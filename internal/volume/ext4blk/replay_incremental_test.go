package ext4blk_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"slices"
	"testing"
	"time"

	"github.com/starsrc/bowl/internal/layer"
	"github.com/starsrc/bowl/internal/objectstore"
	"github.com/starsrc/bowl/internal/volume/ext4blk"
	"github.com/starsrc/bowl/internal/volume/ext4meta"
)

type recordedWriteOp struct {
	Ino       layer.Ino
	Offset    int64
	Size      int64
	Replace   bool
	PunchHole bool
	Truncate  bool
	BytesRead int64
}

type recordingUpperWriter struct {
	nextIno      layer.Ino
	files        map[layer.Ino][]byte
	attrs        map[layer.Ino]layer.Attr
	batchCalls   int
	recordedOps  []recordedWriteOp
	setAttrCalls int
}

func newRecordingUpperWriter(initial map[layer.Ino][]byte, attrs map[layer.Ino]layer.Attr) *recordingUpperWriter {
	u := &recordingUpperWriter{
		nextIno: 100,
		files:   make(map[layer.Ino][]byte, len(initial)),
		attrs:   make(map[layer.Ino]layer.Attr, len(attrs)),
	}
	for ino, data := range initial {
		u.files[ino] = slices.Clone(data)
		if ino >= u.nextIno {
			u.nextIno = ino + 1
		}
	}
	for ino, a := range attrs {
		u.attrs[ino] = a
		if ino >= u.nextIno {
			u.nextIno = ino + 1
		}
	}
	return u
}

func (u *recordingUpperWriter) resetStats() {
	u.batchCalls = 0
	u.recordedOps = nil
	u.setAttrCalls = 0
}

func (u *recordingUpperWriter) allocIno(kind layer.Kind, meta layer.CreateMeta) layer.Attr {
	ino := u.nextIno
	u.nextIno++
	a := layer.Attr{
		Ino:  ino,
		Kind: kind,
		Mode: meta.Mode,
		UID:  meta.UID,
		GID:  meta.GID,
		Rdev: meta.Rdev,
	}
	if meta.Atime != nil {
		a.Atime = *meta.Atime
	}
	if meta.Mtime != nil {
		a.Mtime = *meta.Mtime
	}
	if meta.Ctime != nil {
		a.Ctime = *meta.Ctime
	}
	u.attrs[ino] = a
	if kind == layer.KindRegular {
		u.files[ino] = nil
	}
	return a
}

func (u *recordingUpperWriter) CreateFile(_ context.Context, _ layer.Ino, _ string, meta layer.CreateMeta) (layer.Attr, error) {
	return u.allocIno(layer.KindRegular, meta), nil
}

func (u *recordingUpperWriter) Mkdir(_ context.Context, _ layer.Ino, _ string, meta layer.CreateMeta) (layer.Attr, error) {
	return u.allocIno(layer.KindDir, meta), nil
}

func (u *recordingUpperWriter) Symlink(_ context.Context, _ layer.Ino, _, _ string, meta layer.CreateMeta) (layer.Attr, error) {
	return u.allocIno(layer.KindSymlink, meta), nil
}

func (u *recordingUpperWriter) Mknod(_ context.Context, _ layer.Ino, _ string, kind layer.Kind, meta layer.CreateMeta) (layer.Attr, error) {
	return u.allocIno(kind, meta), nil
}

func (u *recordingUpperWriter) Link(_ context.Context, _ layer.Ino, _ string, targetIno layer.Ino) (layer.Attr, error) {
	return u.attrs[targetIno], nil
}

func (u *recordingUpperWriter) Unlink(_ context.Context, _ layer.Ino, _ string) error { return nil }
func (u *recordingUpperWriter) Rmdir(_ context.Context, _ layer.Ino, _ string) error  { return nil }
func (u *recordingUpperWriter) Rename(_ context.Context, _ layer.Ino, _ string, _ layer.Ino, _ string) error {
	return nil
}

func (u *recordingUpperWriter) WriteFilesBatch(_ context.Context, writes []layer.FileDataWrite) error {
	u.batchCalls++
	for i, w := range writes {
		op := recordedWriteOp{
			Ino:       w.Ino,
			Offset:    w.Offset,
			Size:      w.Size,
			Replace:   w.Replace,
			PunchHole: w.PunchHole,
			Truncate:  w.Truncate,
		}
		switch {
		case w.PunchHole:
			if w.Replace || w.Truncate || w.Size <= 0 || w.Reader != nil {
				return fmt.Errorf("invalid PunchHole op %d: %+v", i, w)
			}
			cur := u.files[w.Ino]
			end := min(w.Offset+w.Size, int64(len(cur)))
			if w.Offset < end {
				clear(cur[w.Offset:end])
			}
		case w.Truncate:
			if w.Replace || w.PunchHole || w.Size != 0 || w.Reader != nil {
				return fmt.Errorf("invalid Truncate op %d: %+v", i, w)
			}
			cur := u.files[w.Ino]
			if w.Offset <= int64(len(cur)) {
				u.files[w.Ino] = cur[:w.Offset]
			} else {
				next := make([]byte, w.Offset)
				copy(next, cur)
				u.files[w.Ino] = next
			}
		case w.Replace:
			if w.Offset != 0 {
				return fmt.Errorf("invalid Replace op %d with offset %d", i, w.Offset)
			}
			if w.Size == 0 {
				u.files[w.Ino] = nil
			} else {
				if w.Reader == nil {
					return fmt.Errorf("Replace op %d nil reader", i)
				}
				data, err := io.ReadAll(w.Reader)
				if err != nil {
					return err
				}
				if int64(len(data)) != w.Size {
					return fmt.Errorf("Replace op %d read %d != declared %d", i, len(data), w.Size)
				}
				op.BytesRead = int64(len(data))
				u.files[w.Ino] = data
			}
		default:
			if w.Size < 0 || (w.Size > 0 && w.Reader == nil) {
				return fmt.Errorf("invalid partial write op %d: %+v", i, w)
			}
			var data []byte
			if w.Size > 0 {
				var err error
				data, err = io.ReadAll(w.Reader)
				if err != nil {
					return err
				}
				if int64(len(data)) != w.Size {
					return fmt.Errorf("partial write op %d read %d != declared %d", i, len(data), w.Size)
				}
				op.BytesRead = int64(len(data))
			}
			cur := u.files[w.Ino]
			end := w.Offset + w.Size
			if end > int64(len(cur)) {
				next := make([]byte, end)
				copy(next, cur)
				cur = next
			}
			copy(cur[w.Offset:end], data)
			u.files[w.Ino] = cur
		}
		u.recordedOps = append(u.recordedOps, op)
	}
	return nil
}

func (u *recordingUpperWriter) SetAttr(_ context.Context, ino layer.Ino, in layer.SetAttrInput) (layer.Attr, error) {
	u.setAttrCalls++
	a := u.attrs[ino]
	a.Ino = ino
	if in.Mode != nil {
		a.Mode = *in.Mode
	}
	if in.UID != nil {
		a.UID = *in.UID
	}
	if in.GID != nil {
		a.GID = *in.GID
	}
	if in.Rdev != nil {
		a.Rdev = *in.Rdev
	}
	if in.Atime != nil {
		a.Atime = *in.Atime
	}
	if in.Mtime != nil {
		a.Mtime = *in.Mtime
	}
	if in.Ctime != nil {
		a.Ctime = *in.Ctime
	}
	u.attrs[ino] = a
	return a, nil
}

func (u *recordingUpperWriter) SetXattr(_ context.Context, _ layer.Ino, _ string, _ []byte) error {
	return nil
}
func (u *recordingUpperWriter) RemoveXattr(_ context.Context, _ layer.Ino, _ string) error {
	return nil
}
func (u *recordingUpperWriter) QuotaLimits() (int64, int64)  { return 0, 0 }
func (u *recordingUpperWriter) CurrentUsage() (int64, int64) { return 0, 0 }

type ext4TestDisk struct {
	t        *testing.T
	ic       *ext4blk.ImageCache
	img      *ext4blk.SharedImage
	dev      *ext4blk.CoWDevice
	manifest *ext4meta.BaseManifest
	upper    *recordingUpperWriter
	sb       ext4meta.Superblock
	itableLo uint32
	nextLBA  uint64
}

func newExt4TestDisk(t *testing.T, files map[string][]byte) *ext4TestDisk {
	t.Helper()
	ctx := context.Background()
	now := time.Unix(1700000000, 0).UTC()

	names := make([]string, 0, len(files))
	for name := range files {
		names = append(names, name)
	}
	slices.Sort(names)

	objs := make(map[objectstore.ObjectKey][]byte, len(names))
	initialUpper := make(map[layer.Ino][]byte, len(names))
	initialAttrs := make(map[layer.Ino]layer.Attr, len(names)+1)

	rootEntries := make([]layer.DirEntry, 0, len(names))
	inodes := make([]layer.ExportedInode, 0, len(names)+1)
	rootAttr := layer.Attr{
		Ino: layer.RootIno, Kind: layer.KindDir, Mode: 0o755, Nlink: 2,
		Ctime: now, Mtime: now, Atime: now,
	}
	initialAttrs[layer.RootIno] = rootAttr

	for i, name := range names {
		ino := layer.Ino(i + 2)
		data := files[name]
		rootEntries = append(rootEntries, layer.DirEntry{
			Name: name,
			Ino:  ino,
			Kind: layer.KindRegular,
		})
		attr := layer.Attr{
			Ino: ino, Kind: layer.KindRegular, Mode: 0o644, Nlink: 1, Size: int64(len(data)),
			Ctime: now, Mtime: now, Atime: now,
		}
		initialAttrs[ino] = attr
		initialUpper[ino] = data

		var exts []layer.FileExtent
		if len(data) > 0 {
			key := objectstore.ObjectKey(fmt.Sprintf("01900000-0000-7000-8000-%012d", i+1))
			objs[key] = slices.Clone(data)
			exts = []layer.FileExtent{{
				FileOffset:   0,
				Length:       int64(len(data)),
				Key:          key,
				ObjectOffset: 0,
			}}
		}
		inodes = append(inodes, layer.ExportedInode{
			Attr:      attr,
			ParentIno: layer.RootIno,
			Extents:   exts,
		})
	}
	allInodes := append([]layer.ExportedInode{{
		Attr:      rootAttr,
		ParentIno: layer.RootIno,
		Entries:   rootEntries,
	}}, inodes...)

	bundle, err := ext4meta.SynthesizeBundle(allInodes, 128<<20)
	if err != nil {
		t.Fatalf("SynthesizeBundle: %v", err)
	}
	ic, err := ext4blk.NewImageCache(t.TempDir(), 2)
	if err != nil {
		t.Fatalf("NewImageCache: %v", err)
	}
	t.Cleanup(func() { _ = ic.Close() })

	id, _ := layer.GenerateLayerID()
	img, err := ic.Acquire(ctx, id, func(context.Context) (*ext4meta.Bundle, error) {
		return bundle, nil
	}, mapExtentReader{objs: objs})
	if err != nil {
		t.Fatalf("Acquire: %v", err)
	}
	t.Cleanup(func() { _ = img.Release() })

	dev, err := ext4blk.NewCoWDevice(img, t.TempDir(), "inc-dev", false)
	if err != nil {
		t.Fatalf("NewCoWDevice: %v", err)
	}
	t.Cleanup(func() { _ = dev.Close() })

	sbBuf := make([]byte, ext4meta.SuperblockSize)
	if _, err := dev.ReadAt(sbBuf, ext4meta.SuperblockOffset); err != nil {
		t.Fatalf("ReadAt sb: %v", err)
	}
	sb, err := ext4meta.DecodeSuperblock(sbBuf)
	if err != nil {
		t.Fatalf("DecodeSuperblock: %v", err)
	}
	gdBuf := make([]byte, ext4meta.GroupDescSize)
	if _, err := dev.ReadAt(gdBuf, ext4meta.BlockSize); err != nil {
		t.Fatalf("ReadAt gd: %v", err)
	}
	gd, err := ext4meta.DecodeGroupDesc(gdBuf)
	if err != nil {
		t.Fatalf("DecodeGroupDesc: %v", err)
	}

	return &ext4TestDisk{
		t:        t,
		ic:       ic,
		img:      img,
		dev:      dev,
		manifest: img.BaseManifest(),
		upper:    newRecordingUpperWriter(initialUpper, initialAttrs),
		sb:       sb,
		itableLo: gd.InodeTableLo,
		nextLBA:  20000,
	}
}

func (d *ext4TestDisk) allocLBAs(count uint64) uint64 {
	start := d.nextLBA
	d.nextLBA += count
	return start
}

func (d *ext4TestDisk) inodeOffset(ext4Ino uint32) int64 {
	local := (ext4Ino - 1) % d.sb.InodesPerGroup
	return int64(d.itableLo)*ext4meta.BlockSize + int64(local)*int64(d.sb.InodeSize)
}

func (d *ext4TestDisk) readInode(ext4Ino uint32) ext4meta.RawInode {
	d.t.Helper()
	raw := make([]byte, d.sb.InodeSize)
	if _, err := d.dev.ReadAt(raw, d.inodeOffset(ext4Ino)); err != nil {
		d.t.Fatalf("ReadAt inode %d: %v", ext4Ino, err)
	}
	in, err := ext4meta.DecodeInode(raw)
	if err != nil {
		d.t.Fatalf("DecodeInode %d: %v", ext4Ino, err)
	}
	return in
}

func (d *ext4TestDisk) writeInode(ext4Ino uint32, in ext4meta.RawInode) {
	d.t.Helper()
	raw := make([]byte, d.sb.InodeSize)
	if err := ext4meta.EncodeInode(raw, in); err != nil {
		d.t.Fatalf("EncodeInode %d: %v", ext4Ino, err)
	}
	if _, err := d.dev.WriteAt(raw, d.inodeOffset(ext4Ino)); err != nil {
		d.t.Fatalf("WriteAt inode %d: %v", ext4Ino, err)
	}
}

func setInlineExtents(in *ext4meta.RawInode, leaves []ext4meta.ExtentLeaf) {
	if len(leaves) > int(ext4meta.ExtentMaxEntriesInode) {
		panic("too many inline extents for test helper")
	}
	in.Flags |= ext4meta.InodeFlagExtents
	clear(in.Block[:])
	ext4meta.EncodeExtentHeader(in.Block[0:12], ext4meta.ExtentHeader{
		Magic:   ext4meta.ExtentMagic,
		Entries: uint16(len(leaves)),
		Max:     ext4meta.ExtentMaxEntriesInode,
		Depth:   0,
	})
	for i, lf := range leaves {
		off := 12 + i*12
		ext4meta.EncodeExtentLeaf(in.Block[off:off+12], lf)
	}
}

func (d *ext4TestDisk) commit() {
	d.t.Helper()
	d.upper.resetStats()
	snap, err := d.dev.Snapshot()
	if err != nil {
		d.t.Fatalf("Snapshot: %v", err)
	}
	next, err := ext4blk.ReplayDiffToUpper(context.Background(), d.upper, d.manifest, snap)
	if err != nil {
		_ = d.dev.AbortSnapshot(snap)
		d.t.Fatalf("ReplayDiffToUpper: %v", err)
	}
	if err := d.dev.CommitSnapshot(snap); err != nil {
		d.t.Fatalf("CommitSnapshot: %v", err)
	}
	d.manifest = next
}

func makePattern(n int, seed byte) []byte {
	out := make([]byte, n)
	for i := range out {
		out[i] = byte((i*31 + int(seed)*17 + 3) & 0xFF)
	}
	return out
}

func TestReplayIncrementalPartialOverwriteMultiMiB(t *testing.T) {
	const fileSize = 4 << 20
	const bs = ext4meta.BlockSize
	orig := makePattern(fileSize, 1)

	d := newExt4TestDisk(t, map[string][]byte{"big.bin": orig})
	entry := d.manifest.ByPath()["/big.bin"]
	if entry == nil || len(entry.Ext4Leaves) == 0 {
		t.Fatalf("expected /big.bin with populated Ext4Leaves")
	}

	const targetLBlk = 512
	var physLBA uint64
	found := false
	for _, lf := range entry.Ext4Leaves {
		if targetLBlk >= lf.LogicalBlock && targetLBlk < lf.LogicalBlock+uint32(lf.Length) {
			physLBA = lf.PhysicalBlock + uint64(targetLBlk-lf.LogicalBlock)
			found = true
			break
		}
	}
	if !found {
		t.Fatalf("could not locate physical LBA for logical block %d", targetLBlk)
	}

	patch := bytes.Repeat([]byte{0xAB}, bs)
	if _, err := d.dev.WriteAt(patch, int64(physLBA)*bs); err != nil {
		t.Fatalf("WriteAt patch: %v", err)
	}
	in := d.readInode(entry.Ext4Ino)
	in.Mtime = in.Mtime.Add(time.Minute)
	d.writeInode(entry.Ext4Ino, in)

	d.commit()

	if d.upper.batchCalls != 1 {
		t.Fatalf("expected 1 WriteFilesBatch call, got %d", d.upper.batchCalls)
	}
	if len(d.upper.recordedOps) != 1 {
		t.Fatalf("expected 1 FileDataWrite op, got %+v", d.upper.recordedOps)
	}
	op := d.upper.recordedOps[0]
	if op.Replace || op.PunchHole || op.Truncate || op.Offset != targetLBlk*bs || op.Size != bs || op.BytesRead != bs {
		t.Fatalf("unexpected FileDataWrite op: %+v", op)
	}

	want := slices.Clone(orig)
	copy(want[targetLBlk*bs:(targetLBlk+1)*bs], patch)
	if !bytes.Equal(d.upper.files[entry.LayerIno], want) {
		t.Fatalf("replayed content mismatch after 4 KiB partial overwrite")
	}
}

func TestReplayIncrementalAppendAlignedAndUnaligned(t *testing.T) {
	const bs = ext4meta.BlockSize
	alignedInit := makePattern(8*bs, 2)
	unalignedInit := makePattern(3*bs+777, 3)

	d := newExt4TestDisk(t, map[string][]byte{
		"aligned.bin":   alignedInit,
		"unaligned.bin": unalignedInit,
	})

	alignedEntry := d.manifest.ByPath()["/aligned.bin"]
	alignedAppendLBA := d.allocLBAs(2)
	alignedTail := makePattern(2*bs, 9)
	if _, err := d.dev.WriteAt(alignedTail, int64(alignedAppendLBA)*bs); err != nil {
		t.Fatalf("WriteAt aligned tail: %v", err)
	}
	inA := d.readInode(alignedEntry.Ext4Ino)
	leavesA := append(slices.Clone(alignedEntry.Ext4Leaves), ext4meta.ExtentLeaf{
		LogicalBlock:  8,
		Length:        2,
		PhysicalBlock: alignedAppendLBA,
	})
	setInlineExtents(&inA, leavesA)
	inA.Size = uint64(len(alignedInit) + len(alignedTail))
	d.writeInode(alignedEntry.Ext4Ino, inA)

	unalignedEntry := d.manifest.ByPath()["/unaligned.bin"]
	extra := makePattern(5000, 11)
	unalignedTailBlk3 := make([]byte, bs)

	var blk3Phys uint64
	for _, lf := range unalignedEntry.Ext4Leaves {
		if 3 >= lf.LogicalBlock && 3 < lf.LogicalBlock+uint32(lf.Length) {
			blk3Phys = lf.PhysicalBlock + uint64(3-lf.LogicalBlock)
		}
	}
	if _, err := d.dev.ReadAt(unalignedTailBlk3, int64(blk3Phys)*bs); err != nil {
		t.Fatalf("ReadAt blk3: %v", err)
	}
	copy(unalignedTailBlk3[777:], extra[:bs-777])
	if _, err := d.dev.WriteAt(unalignedTailBlk3, int64(blk3Phys)*bs); err != nil {
		t.Fatalf("WriteAt blk3: %v", err)
	}
	blk4Phys := d.allocLBAs(1)
	blk4Data := make([]byte, bs)
	copy(blk4Data, extra[bs-777:])
	if _, err := d.dev.WriteAt(blk4Data, int64(blk4Phys)*bs); err != nil {
		t.Fatalf("WriteAt blk4: %v", err)
	}
	inU := d.readInode(unalignedEntry.Ext4Ino)
	leavesU := append(slices.Clone(unalignedEntry.Ext4Leaves), ext4meta.ExtentLeaf{
		LogicalBlock:  4,
		Length:        1,
		PhysicalBlock: blk4Phys,
	})
	setInlineExtents(&inU, leavesU)
	inU.Size = uint64(len(unalignedInit) + len(extra))
	d.writeInode(unalignedEntry.Ext4Ino, inU)

	d.commit()

	opsByIno := make(map[layer.Ino][]recordedWriteOp)
	for _, op := range d.upper.recordedOps {
		opsByIno[op.Ino] = append(opsByIno[op.Ino], op)
	}

	aOps := opsByIno[alignedEntry.LayerIno]
	if len(aOps) != 1 || aOps[0].Replace || aOps[0].Offset != 8*bs || aOps[0].Size != 2*bs {
		t.Fatalf("unexpected ops for aligned.bin: %+v", aOps)
	}
	if !bytes.Equal(d.upper.files[alignedEntry.LayerIno], append(slices.Clone(alignedInit), alignedTail...)) {
		t.Fatalf("aligned.bin content mismatch")
	}

	uOps := opsByIno[unalignedEntry.LayerIno]
	wantUOff := int64(3 * bs)
	wantUSize := int64(len(unalignedInit)+len(extra)) - wantUOff
	if len(uOps) != 1 || uOps[0].Replace || uOps[0].Offset != wantUOff || uOps[0].Size != wantUSize {
		t.Fatalf("unexpected ops for unaligned.bin: %+v (want off=%d size=%d)", uOps, wantUOff, wantUSize)
	}
	if !bytes.Equal(d.upper.files[unalignedEntry.LayerIno], append(slices.Clone(unalignedInit), extra...)) {
		t.Fatalf("unaligned.bin content mismatch")
	}
}

func TestReplayIncrementalMetadataOnlyZeroBatchWrites(t *testing.T) {
	orig := makePattern(64*1024, 5)
	d := newExt4TestDisk(t, map[string][]byte{"meta.bin": orig})
	entry := d.manifest.ByPath()["/meta.bin"]

	in := d.readInode(entry.Ext4Ino)
	newMtime := in.Mtime.Add(2 * time.Hour)
	in.Mtime = newMtime
	in.Mode = (in.Mode & ext4meta.ModeTypeMask) | 0o600
	d.writeInode(entry.Ext4Ino, in)

	d.commit()

	if d.upper.batchCalls != 0 || len(d.upper.recordedOps) != 0 {
		t.Fatalf("expected 0 WriteFilesBatch calls for mtime/mode-only change, got calls=%d ops=%+v", d.upper.batchCalls, d.upper.recordedOps)
	}
	if d.upper.setAttrCalls == 0 {
		t.Fatalf("expected SetAttr to be called for metadata-only change")
	}
	gotAttr := d.upper.attrs[entry.LayerIno]
	if gotAttr.Mode != 0o600 || !gotAttr.Mtime.Equal(newMtime) {
		t.Fatalf("updated attr mismatch: mode=%o mtime=%v", gotAttr.Mode, gotAttr.Mtime)
	}
	if !bytes.Equal(d.upper.files[entry.LayerIno], orig) {
		t.Fatalf("file data unexpectedly altered")
	}
}

func TestReplayIncrementalTruncateSparseHolePunchAndNewSparse(t *testing.T) {
	const bs = ext4meta.BlockSize
	shrinkOrig := makePattern(8*bs, 1)
	growOrig := makePattern(2*bs, 2)
	holeOrig := makePattern(6*bs, 3)

	d := newExt4TestDisk(t, map[string][]byte{
		"shrink.bin": shrinkOrig,
		"grow.bin":   growOrig,
		"hole.bin":   holeOrig,
	})

	shrinkEntry := d.manifest.ByPath()["/shrink.bin"]
	inS := d.readInode(shrinkEntry.Ext4Ino)
	inS.Size = 3*bs + 123
	setInlineExtents(&inS, []ext4meta.ExtentLeaf{{
		LogicalBlock:  0,
		Length:        4,
		PhysicalBlock: shrinkEntry.Ext4Leaves[0].PhysicalBlock,
	}})
	d.writeInode(shrinkEntry.Ext4Ino, inS)

	growEntry := d.manifest.ByPath()["/grow.bin"]
	inG := d.readInode(growEntry.Ext4Ino)
	inG.Size = 10 * bs
	d.writeInode(growEntry.Ext4Ino, inG)

	holeEntry := d.manifest.ByPath()["/hole.bin"]
	holeBasePhys := holeEntry.Ext4Leaves[0].PhysicalBlock
	inH := d.readInode(holeEntry.Ext4Ino)
	setInlineExtents(&inH, []ext4meta.ExtentLeaf{
		{LogicalBlock: 0, Length: 2, PhysicalBlock: holeBasePhys},
		{LogicalBlock: 3, Length: 1, PhysicalBlock: holeBasePhys + 3, Unwritten: true},
		{LogicalBlock: 4, Length: 2, PhysicalBlock: holeBasePhys + 4},
	})
	d.writeInode(holeEntry.Ext4Ino, inH)

	const newExt4Ino uint32 = 20
	newBlk2 := d.allocLBAs(1)
	newBlk5 := d.allocLBAs(1)
	newBlk6 := d.allocLBAs(1)
	p2 := makePattern(bs, 21)
	p5 := makePattern(bs, 22)
	if _, err := d.dev.WriteAt(p2, int64(newBlk2)*bs); err != nil {
		t.Fatalf("WriteAt newsparse blk2: %v", err)
	}
	if _, err := d.dev.WriteAt(p5, int64(newBlk5)*bs); err != nil {
		t.Fatalf("WriteAt newsparse blk5: %v", err)
	}
	if _, err := d.dev.WriteAt(bytes.Repeat([]byte{0xFF}, bs), int64(newBlk6)*bs); err != nil {
		t.Fatalf("WriteAt newsparse blk6: %v", err)
	}
	now := time.Unix(1700001234, 0).UTC()
	newIno := ext4meta.RawInode{
		Mode:       ext4meta.S_IFREG | 0o644,
		Size:       8 * bs,
		LinksCount: 1,
		Atime:      now,
		Mtime:      now,
		Ctime:      now,
	}
	setInlineExtents(&newIno, []ext4meta.ExtentLeaf{
		{LogicalBlock: 2, Length: 1, PhysicalBlock: newBlk2},
		{LogicalBlock: 5, Length: 1, PhysicalBlock: newBlk5},
		{LogicalBlock: 6, Length: 1, PhysicalBlock: newBlk6, Unwritten: true},
	})
	d.writeInode(newExt4Ino, newIno)

	rootIno := d.readInode(ext4meta.RootIno)
	rootLeaf, err := ext4meta.DecodeExtentLeaf(rootIno.Block[12:24])
	if err != nil {
		t.Fatalf("DecodeExtentLeaf root: %v", err)
	}
	dirBlk := make([]byte, bs)
	appendDirEntry := func(buf []byte, off int, ino uint32, ft uint8, name string, last bool) int {
		recLen := ((8 + len(name) + 3) / 4) * 4
		if last {
			recLen = len(buf) - off
		}
		binary.LittleEndian.PutUint32(buf[off:off+4], ino)
		binary.LittleEndian.PutUint16(buf[off+4:off+6], uint16(recLen))
		buf[off+6] = uint8(len(name))
		buf[off+7] = ft
		copy(buf[off+8:off+8+len(name)], name)
		return off + recLen
	}
	off := 0
	off = appendDirEntry(dirBlk, off, ext4meta.RootIno, ext4meta.FTDir, ".", false)
	off = appendDirEntry(dirBlk, off, ext4meta.RootIno, ext4meta.FTDir, "..", false)
	off = appendDirEntry(dirBlk, off, growEntry.Ext4Ino, ext4meta.FTRegFile, "grow.bin", false)
	off = appendDirEntry(dirBlk, off, holeEntry.Ext4Ino, ext4meta.FTRegFile, "hole.bin", false)
	off = appendDirEntry(dirBlk, off, shrinkEntry.Ext4Ino, ext4meta.FTRegFile, "shrink.bin", false)
	_ = appendDirEntry(dirBlk, off, newExt4Ino, ext4meta.FTRegFile, "newsparse.bin", true)
	if _, err := d.dev.WriteAt(dirBlk, int64(rootLeaf.PhysicalBlock)*bs); err != nil {
		t.Fatalf("WriteAt root dirBlk: %v", err)
	}

	d.commit()

	opsByIno := make(map[layer.Ino][]recordedWriteOp)
	for _, op := range d.upper.recordedOps {
		opsByIno[op.Ino] = append(opsByIno[op.Ino], op)
	}

	sOps := opsByIno[shrinkEntry.LayerIno]
	if len(sOps) != 1 || !sOps[0].Truncate || sOps[0].Offset != 3*bs+123 {
		t.Fatalf("unexpected shrink.bin ops: %+v", sOps)
	}
	if !bytes.Equal(d.upper.files[shrinkEntry.LayerIno], shrinkOrig[:3*bs+123]) {
		t.Fatalf("shrink.bin content mismatch")
	}

	gOps := opsByIno[growEntry.LayerIno]
	if len(gOps) != 1 || !gOps[0].Truncate || gOps[0].Offset != 10*bs {
		t.Fatalf("unexpected grow.bin ops: %+v", gOps)
	}
	wantGrow := make([]byte, 10*bs)
	copy(wantGrow, growOrig)
	if !bytes.Equal(d.upper.files[growEntry.LayerIno], wantGrow) {
		t.Fatalf("grow.bin content mismatch")
	}

	hOps := opsByIno[holeEntry.LayerIno]
	if len(hOps) != 1 || !hOps[0].PunchHole || hOps[0].Offset != 2*bs || hOps[0].Size != 2*bs {
		t.Fatalf("unexpected hole.bin ops: %+v", hOps)
	}
	wantHole := slices.Clone(holeOrig)
	clear(wantHole[2*bs : 4*bs])
	if !bytes.Equal(d.upper.files[holeEntry.LayerIno], wantHole) {
		t.Fatalf("hole.bin content mismatch")
	}

	newEntry := d.manifest.ByPath()["/newsparse.bin"]
	if newEntry == nil {
		t.Fatalf("missing /newsparse.bin in next manifest")
	}
	nOps := opsByIno[newEntry.LayerIno]
	if len(nOps) != 3 ||
		nOps[0].Replace || nOps[0].Offset != 2*bs || nOps[0].Size != bs ||
		nOps[1].Replace || nOps[1].Offset != 5*bs || nOps[1].Size != bs ||
		!nOps[2].Truncate || nOps[2].Offset != 8*bs {
		t.Fatalf("unexpected newsparse.bin ops: %+v", nOps)
	}
	wantNew := make([]byte, 8*bs)
	copy(wantNew[2*bs:3*bs], p2)
	copy(wantNew[5*bs:6*bs], p5)
	if !bytes.Equal(d.upper.files[newEntry.LayerIno], wantNew) {
		t.Fatalf("newsparse.bin content mismatch")
	}
}

func TestReplayIncrementalConsecutiveHotCommitsAndRemappedBlock(t *testing.T) {
	const bs = ext4meta.BlockSize
	c0Data := makePattern(4*bs, 1)
	d := newExt4TestDisk(t, map[string][]byte{"chain.bin": c0Data})
	entry := d.manifest.ByPath()["/chain.bin"]
	c0Phys := entry.Ext4Leaves[0].PhysicalBlock

	c1AppendLBA := d.allocLBAs(4)
	c1Append := makePattern(4*bs, 2)
	if _, err := d.dev.WriteAt(c1Append, int64(c1AppendLBA)*bs); err != nil {
		t.Fatalf("WriteAt C1 append: %v", err)
	}
	in := d.readInode(entry.Ext4Ino)
	in.Size = 8 * bs
	setInlineExtents(&in, []ext4meta.ExtentLeaf{
		{LogicalBlock: 0, Length: 4, PhysicalBlock: c0Phys},
		{LogicalBlock: 4, Length: 4, PhysicalBlock: c1AppendLBA},
	})
	d.writeInode(entry.Ext4Ino, in)

	d.commit()
	if len(d.upper.recordedOps) != 1 || d.upper.recordedOps[0].Offset != 4*bs || d.upper.recordedOps[0].Size != 4*bs {
		t.Fatalf("C1 expected single append write [4*bs, 8*bs), got %+v", d.upper.recordedOps)
	}

	c2Patch := bytes.Repeat([]byte{0x7E}, bs)
	if _, err := d.dev.WriteAt(c2Patch, int64(c0Phys+1)*bs); err != nil {
		t.Fatalf("WriteAt C2 patch: %v", err)
	}
	d.commit()
	if len(d.upper.recordedOps) != 1 || d.upper.recordedOps[0].Replace || d.upper.recordedOps[0].Offset != bs || d.upper.recordedOps[0].Size != bs {
		t.Fatalf("C2 expected only single 4 KiB overwrite at offset %d, got %+v", bs, d.upper.recordedOps)
	}
	wantC2 := append(slices.Clone(c0Data), c1Append...)
	copy(wantC2[bs:2*bs], c2Patch)
	if !bytes.Equal(d.upper.files[entry.LayerIno], wantC2) {
		t.Fatalf("C2 content mismatch")
	}

	in = d.readInode(entry.Ext4Ino)
	setInlineExtents(&in, []ext4meta.ExtentLeaf{
		{LogicalBlock: 0, Length: 2, PhysicalBlock: c0Phys},
		{LogicalBlock: 2, Length: 1, PhysicalBlock: c1AppendLBA},
		{LogicalBlock: 3, Length: 1, PhysicalBlock: c0Phys + 3},
		{LogicalBlock: 4, Length: 4, PhysicalBlock: c1AppendLBA},
	})
	d.writeInode(entry.Ext4Ino, in)

	d.commit()
	if len(d.upper.recordedOps) != 1 || d.upper.recordedOps[0].Replace || d.upper.recordedOps[0].Offset != 2*bs || d.upper.recordedOps[0].Size != bs {
		t.Fatalf("C3 expected single 4 KiB write for remapped block 2, got %+v", d.upper.recordedOps)
	}
	wantC3 := slices.Clone(wantC2)
	copy(wantC3[2*bs:3*bs], c1Append[0:bs])
	if !bytes.Equal(d.upper.files[entry.LayerIno], wantC3) {
		t.Fatalf("C3 remapped block content mismatch")
	}
}

func TestReplayIncrementalBoundaryCases(t *testing.T) {
	const bs = ext4meta.BlockSize
	orig := makePattern(2*bs+500, 7)
	d := newExt4TestDisk(t, map[string][]byte{"edge.bin": orig})
	entry := d.manifest.ByPath()["/edge.bin"]
	basePhys := entry.Ext4Leaves[0].PhysicalBlock

	in := d.readInode(entry.Ext4Ino)
	in.Size = 2*bs + 200
	d.writeInode(entry.Ext4Ino, in)
	d.commit()
	if len(d.upper.recordedOps) != 1 || !d.upper.recordedOps[0].Truncate || d.upper.recordedOps[0].Offset != 2*bs+200 {
		t.Fatalf("tail shrink expected single Truncate, got %+v", d.upper.recordedOps)
	}
	if !bytes.Equal(d.upper.files[entry.LayerIno], orig[:2*bs+200]) {
		t.Fatalf("tail shrink content mismatch")
	}

	in = d.readInode(entry.Ext4Ino)
	in.Size = 2*bs + 400
	d.writeInode(entry.Ext4Ino, in)
	d.commit()
	if len(d.upper.recordedOps) != 1 || d.upper.recordedOps[0].Replace || d.upper.recordedOps[0].Offset != 2*bs || d.upper.recordedOps[0].Size != 400 {
		t.Fatalf("tail grow expected single write of [2*bs, 2*bs+400), got %+v", d.upper.recordedOps)
	}
	if !bytes.Equal(d.upper.files[entry.LayerIno], orig[:2*bs+400]) {
		t.Fatalf("tail grow content mismatch")
	}

	fullNew := makePattern(2*bs, 13)
	if _, err := d.dev.WriteAt(fullNew, int64(basePhys)*bs); err != nil {
		t.Fatalf("WriteAt fullNew: %v", err)
	}
	in = d.readInode(entry.Ext4Ino)
	in.Size = 2 * bs
	setInlineExtents(&in, []ext4meta.ExtentLeaf{{LogicalBlock: 0, Length: 2, PhysicalBlock: basePhys}})
	d.writeInode(entry.Ext4Ino, in)
	d.commit()
	if len(d.upper.recordedOps) != 1 || !d.upper.recordedOps[0].Replace || d.upper.recordedOps[0].Offset != 0 || d.upper.recordedOps[0].Size != 2*bs {
		t.Fatalf("full overwrite expected single Replace op, got %+v", d.upper.recordedOps)
	}
	if !bytes.Equal(d.upper.files[entry.LayerIno], fullNew) {
		t.Fatalf("full overwrite content mismatch")
	}

	in = d.readInode(entry.Ext4Ino)
	in.Size = 0
	setInlineExtents(&in, nil)
	d.writeInode(entry.Ext4Ino, in)
	d.commit()
	if len(d.upper.recordedOps) != 1 || !d.upper.recordedOps[0].Replace || d.upper.recordedOps[0].Size != 0 {
		t.Fatalf("truncate-to-0 expected single Replace(0), got %+v", d.upper.recordedOps)
	}
	if len(d.upper.files[entry.LayerIno]) != 0 {
		t.Fatalf("expected empty file after truncate-to-0")
	}

	in = d.readInode(entry.Ext4Ino)
	in.Mtime = in.Mtime.Add(time.Minute)
	d.writeInode(entry.Ext4Ino, in)
	d.commit()
	if d.upper.batchCalls != 0 || len(d.upper.recordedOps) != 0 {
		t.Fatalf("expected 0 writes on unchanged empty file, got %+v", d.upper.recordedOps)
	}
}
