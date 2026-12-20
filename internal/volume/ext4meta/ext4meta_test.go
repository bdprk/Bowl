package ext4meta_test

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/starsrc/bowl/internal/layer"
	"github.com/starsrc/bowl/internal/objectstore"
	"github.com/starsrc/bowl/internal/volume/ext4meta"
)

func TestFormatHelpersRoundTrip(t *testing.T) {
	times := []time.Time{
		time.Date(2026, 12, 18, 11, 22, 33, 123456789, time.UTC),
		time.Date(2045, 6, 15, 8, 30, 0, 987654321, time.UTC),
		time.Unix(0, 0).UTC(),
	}
	for _, ts := range times {
		lo, extra := ext4meta.EncodeExt4Timestamp(ts)
		got := ext4meta.DecodeExt4Timestamp(lo, extra)
		if !got.Equal(ts) {
			t.Fatalf("timestamp round-trip: got %v, want %v", got, ts)
		}
	}

	rdevs := [][2]uint32{
		{1, 3},
		{255, 255},
		{259, 0},
		{300, 1024},
	}
	for _, pair := range rdevs {
		dev := ext4meta.EncodeDev(pair[0], pair[1])
		maj, min := ext4meta.DecodeDev(dev)
		if maj != pair[0] || min != pair[1] {
			t.Fatalf("EncodeDev/DecodeDev(%d,%d) = (%d,%d)", pair[0], pair[1], maj, min)
		}
		var blk [60]byte
		ext4meta.EncodeExt4Rdev(&blk, dev)
		gotDev := ext4meta.DecodeExt4Rdev(blk)
		if gotDev != dev {
			t.Fatalf("EncodeExt4Rdev/DecodeExt4Rdev(%d,%d): got %d, want %d", pair[0], pair[1], gotDev, dev)
		}
	}

	for _, g := range []uint32{0, 1, 3, 5, 7, 9, 25, 27, 49, 81} {
		if !ext4meta.HasSuper(g) {
			t.Fatalf("HasSuper(%d) = false, want true", g)
		}
	}
	for _, g := range []uint32{2, 4, 6, 8, 10, 15, 21, 35} {
		if ext4meta.HasSuper(g) {
			t.Fatalf("HasSuper(%d) = true, want false", g)
		}
	}
}

func buildRichInodes() ([]layer.ExportedInode, map[objectstore.ObjectKey][]byte) {
	now := time.Date(2026, 12, 18, 10, 0, 0, 555666777, time.UTC)
	objData := map[objectstore.ObjectKey][]byte{}

	key1 := objectstore.ObjectKey("01900000-0000-7000-8000-000000000001")
	payload1 := bytes.Repeat([]byte("hello-bowl-ext4!"), 1024)
	objData[key1] = payload1

	key2 := objectstore.ObjectKey("01900000-0000-7000-8000-000000000002")
	payload2 := make([]byte, 32*ext4meta.BlockSize)
	for i := range payload2 {
		payload2[i] = byte((i*31 + 7) & 0xFF)
	}
	objData[key2] = payload2

	key3 := objectstore.ObjectKey("01900000-0000-7000-8000-000000000003")
	objData[key3] = []byte("partA-and-partB-subblock-data-1234567890")

	var inodes []layer.ExportedInode
	rootEntries := []layer.DirEntry{
		{Name: "empty.txt", Ino: 2, Kind: layer.KindRegular},
		{Name: "small.txt", Ino: 3, Kind: layer.KindRegular},
		{Name: "hardlink.txt", Ino: 3, Kind: layer.KindRegular},
		{Name: "sparse_multi.bin", Ino: 4, Kind: layer.KindRegular},
		{Name: "subblock.bin", Ino: 5, Kind: layer.KindRegular},
		{Name: "fast.lnk", Ino: 6, Kind: layer.KindSymlink},
		{Name: "slow.lnk", Ino: 7, Kind: layer.KindSymlink},
		{Name: "null.chr", Ino: 8, Kind: layer.KindChar},
		{Name: "disk.blk", Ino: 9, Kind: layer.KindBlock},
		{Name: "pipe.fifo", Ino: 10, Kind: layer.KindFIFO},
		{Name: "ipc.sock", Ino: 11, Kind: layer.KindSocket},
		{Name: "bigdir", Ino: 12, Kind: layer.KindDir},
	}

	inodes = append(inodes,
		layer.ExportedInode{
			Attr: layer.Attr{
				Ino: layer.RootIno, Kind: layer.KindDir, Mode: 0o755, UID: 0, GID: 0, Nlink: 3,
				Atime: now, Mtime: now, Ctime: now,
			},
			ParentIno: layer.RootIno,
			Entries:   rootEntries,
		},
		layer.ExportedInode{
			Attr: layer.Attr{
				Ino: 2, Kind: layer.KindRegular, Mode: 0o644, UID: 1000, GID: 1000, Nlink: 1, Size: 0,
				Atime: now, Mtime: now, Ctime: now,
			},
			ParentIno: layer.RootIno,
			Extents:   []layer.FileExtent{},
		},
		layer.ExportedInode{
			Attr: layer.Attr{
				Ino: 3, Kind: layer.KindRegular, Mode: 0o640, UID: 70000, GID: 70001, Nlink: 2, Size: int64(len(payload1)),
				Atime: now, Mtime: now, Ctime: now,
			},
			ParentIno: layer.RootIno,
			Xattrs: map[string][]byte{
				"user.tag":   []byte("inline-ok"),
				"user.empty": {},
			},
			Extents: []layer.FileExtent{
				{FileOffset: 0, Length: int64(len(payload1)), Key: key1, ObjectOffset: 0},
			},
		},
	)

	var multiExtents []layer.FileExtent
	for i := range 10 {
		multiExtents = append(multiExtents, layer.FileExtent{
			FileOffset:   int64(i*2) * ext4meta.BlockSize,
			Length:       ext4meta.BlockSize,
			Key:          key2,
			ObjectOffset: int64(i) * ext4meta.BlockSize,
		})
	}
	inodes = append(inodes,
		layer.ExportedInode{
			Attr: layer.Attr{
				Ino: 4, Kind: layer.KindRegular, Mode: 0o600, UID: 0, GID: 0, Nlink: 1,
				Size:  20 * ext4meta.BlockSize,
				Atime: now, Mtime: now, Ctime: now,
			},
			ParentIno: layer.RootIno,
			Xattrs: map[string][]byte{
				"user.large":      bytes.Repeat([]byte("X"), 300),
				"security.custom": []byte("cap-value"),
				"trusted.overlay": []byte("yes"),
			},
			Extents: multiExtents,
		},
		layer.ExportedInode{
			Attr: layer.Attr{
				Ino: 5, Kind: layer.KindRegular, Mode: 0o644, UID: 0, GID: 0, Nlink: 1,
				Size:  2500,
				Atime: now, Mtime: now, Ctime: now,
			},
			ParentIno: layer.RootIno,
			Extents: []layer.FileExtent{
				{FileOffset: 0, Length: 5, Key: key3, ObjectOffset: 0},
				{FileOffset: 100, Length: 10, Key: key3, ObjectOffset: 10},
				{FileOffset: 2490, Length: 10, Key: key3, ObjectOffset: 20},
			},
		},
		layer.ExportedInode{
			Attr: layer.Attr{
				Ino: 6, Kind: layer.KindSymlink, Mode: 0o777, UID: 0, GID: 0, Nlink: 1, Size: 9,
				Atime: now, Mtime: now, Ctime: now,
			},
			ParentIno:     layer.RootIno,
			SymlinkTarget: "small.txt",
		},
		layer.ExportedInode{
			Attr: layer.Attr{
				Ino: 7, Kind: layer.KindSymlink, Mode: 0o777, UID: 0, GID: 0, Nlink: 1,
				Size:  int64(len(strings.Repeat("long-segment/", 10))),
				Atime: now, Mtime: now, Ctime: now,
			},
			ParentIno:     layer.RootIno,
			SymlinkTarget: strings.Repeat("long-segment/", 10),
		},
		layer.ExportedInode{
			Attr: layer.Attr{
				Ino: 8, Kind: layer.KindChar, Mode: 0o666, UID: 0, GID: 0, Nlink: 1,
				Rdev:  ext4meta.EncodeDev(1, 3),
				Atime: now, Mtime: now, Ctime: now,
			},
			ParentIno: layer.RootIno,
		},
		layer.ExportedInode{
			Attr: layer.Attr{
				Ino: 9, Kind: layer.KindBlock, Mode: 0o660, UID: 0, GID: 0, Nlink: 1,
				Rdev:  ext4meta.EncodeDev(259, 1024),
				Atime: now, Mtime: now, Ctime: now,
			},
			ParentIno: layer.RootIno,
		},
		layer.ExportedInode{
			Attr: layer.Attr{
				Ino: 10, Kind: layer.KindFIFO, Mode: 0o644, UID: 0, GID: 0, Nlink: 1,
				Atime: now, Mtime: now, Ctime: now,
			},
			ParentIno: layer.RootIno,
		},
		layer.ExportedInode{
			Attr: layer.Attr{
				Ino: 11, Kind: layer.KindSocket, Mode: 0o755, UID: 0, GID: 0, Nlink: 1,
				Atime: now, Mtime: now, Ctime: now,
			},
			ParentIno: layer.RootIno,
		},
	)

	var bigEntries []layer.DirEntry
	nextIno := layer.Ino(100)
	for i := range 220 {
		name := fmt.Sprintf("entry_%04d_padding_name_for_multiblock_dir.txt", i)
		bigEntries = append(bigEntries, layer.DirEntry{
			Name: name,
			Ino:  nextIno,
			Kind: layer.KindRegular,
		})
		inodes = append(inodes, layer.ExportedInode{
			Attr: layer.Attr{
				Ino: nextIno, Kind: layer.KindRegular, Mode: 0o644, UID: 0, GID: 0, Nlink: 1, Size: 0,
				Atime: now, Mtime: now, Ctime: now,
			},
			ParentIno: 12,
			Extents:   []layer.FileExtent{},
		})
		nextIno++
	}
	inodes = append(inodes, layer.ExportedInode{
		Attr: layer.Attr{
			Ino: 12, Kind: layer.KindDir, Mode: 0o755, UID: 0, GID: 0, Nlink: 2,
			Atime: now, Mtime: now, Ctime: now,
		},
		ParentIno: layer.RootIno,
		Entries:   bigEntries,
	})

	return inodes, objData
}

func materializeImage(t *testing.T, bundle *ext4meta.Bundle, objData map[objectstore.ObjectKey][]byte) string {
	t.Helper()
	imgPath := filepath.Join(t.TempDir(), "test.ext4")
	f, err := os.Create(imgPath)
	if err != nil {
		t.Fatalf("create temp image: %v", err)
	}
	defer f.Close()

	if err := f.Truncate(bundle.DiskSizeBytes); err != nil {
		t.Fatalf("truncate image to %d: %v", bundle.DiskSizeBytes, err)
	}
	for _, mb := range bundle.MetaBlocks {
		if _, err := f.WriteAt(mb.Data, int64(mb.LBA)*ext4meta.BlockSize); err != nil {
			t.Fatalf("write meta block %d: %v", mb.LBA, err)
		}
	}
	for _, dr := range bundle.DataRuns {
		src, ok := objData[dr.Extent.Key]
		if !ok {
			t.Fatalf("missing test object %s", dr.Extent.Key)
		}
		chunk := src[dr.Extent.ObjectOffset : dr.Extent.ObjectOffset+dr.Extent.Length]
		off := int64(dr.StartLBA)*ext4meta.BlockSize + int64(dr.BlockOffset)
		if _, err := f.WriteAt(chunk, off); err != nil {
			t.Fatalf("write data run LBA %d: %v", dr.StartLBA, err)
		}
	}
	if err := f.Sync(); err != nil {
		t.Fatalf("sync image: %v", err)
	}
	return imgPath
}

func runFsck(t *testing.T, imgPath string) {
	t.Helper()
	fsckBin, err := exec.LookPath("fsck.ext4")
	if err != nil {
		fsckBin, err = exec.LookPath("e2fsck")
	}
	if err != nil {
		t.Skip("fsck.ext4/e2fsck not installed")
	}
	out, err := exec.Command(fsckBin, "-fn", imgPath).CombinedOutput()
	if err != nil {
		t.Fatalf("%s -fn failed (%v):\n%s", fsckBin, err, string(out))
	}
}

func TestSynthesizeRichImageAndFsck(t *testing.T) {
	inodes, objData := buildRichInodes()

	bundle, err := ext4meta.SynthesizeBundle(inodes, 512<<20)
	if err != nil {
		t.Fatalf("SynthesizeBundle: %v", err)
	}
	if bundle.DiskSizeBytes != 512<<20 {
		t.Fatalf("DiskSizeBytes = %d, want %d", bundle.DiskSizeBytes, 512<<20)
	}
	if bundle.BlockSize != ext4meta.BlockSize {
		t.Fatalf("BlockSize = %d, want %d", bundle.BlockSize, ext4meta.BlockSize)
	}
	if len(bundle.MetaBlocks) == 0 || len(bundle.DataRuns) == 0 {
		t.Fatalf("expected non-empty meta blocks (%d) and data runs (%d)", len(bundle.MetaBlocks), len(bundle.DataRuns))
	}

	byPath := bundle.BaseManifest.ByPath()
	smallEntry := byPath["/small.txt"]
	if smallEntry == nil || byPath["/hardlink.txt"] != smallEntry {
		t.Fatalf("expected /small.txt and /hardlink.txt to share manifest entry")
	}
	if !reflect.DeepEqual(smallEntry.Paths, []string{"/hardlink.txt", "/small.txt"}) {
		t.Fatalf("hardlink paths = %v", smallEntry.Paths)
	}
	if bundle.BaseManifest.ByExt4Ino()[ext4meta.RootIno].LayerIno != layer.RootIno {
		t.Fatalf("root ext4 ino mapping mismatch")
	}
	if bundle.BaseManifest.ByLayerIno()[4].Ext4Ino == 0 {
		t.Fatalf("missing manifest lookup by layer ino")
	}

	imgPath := materializeImage(t, bundle, objData)
	runFsck(t, imgPath)

	if debugfsBin, err := exec.LookPath("debugfs"); err == nil {
		out, err := exec.Command(debugfsBin, "-R", "ea_list /small.txt", imgPath).CombinedOutput()
		if err != nil || !strings.Contains(string(out), "user.tag") {
			t.Fatalf("debugfs inline xattr check failed (%v): %s", err, string(out))
		}
		out, err = exec.Command(debugfsBin, "-R", "ea_list /sparse_multi.bin", imgPath).CombinedOutput()
		if err != nil || !strings.Contains(string(out), "user.large") || !strings.Contains(string(out), "security.custom") {
			t.Fatalf("debugfs external xattr check failed (%v): %s", err, string(out))
		}
		out, err = exec.Command(debugfsBin, "-R", "cat /small.txt", imgPath).CombinedOutput()
		if err != nil {
			t.Fatalf("debugfs cat /small.txt failed: %v", err)
		}
		wantSmall := objData["01900000-0000-7000-8000-000000000001"]
		if !bytes.Contains(out, wantSmall[:64]) {
			t.Fatalf("debugfs cat /small.txt payload mismatch")
		}
		out, err = exec.Command(debugfsBin, "-R", "cat /subblock.bin", imgPath).CombinedOutput()
		if err != nil {
			t.Fatalf("debugfs cat /subblock.bin failed: %v", err)
		}
		if !bytes.Contains(out, []byte("partA")) || !bytes.Contains(out, []byte("partB")) {
			t.Fatalf("debugfs cat /subblock.bin payload mismatch: %q", string(out))
		}
	}
}

func TestSynthesizeAutoExpandTightQuotaAndFsck(t *testing.T) {
	now := time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)
	const fileCount = 9000
	entries := make([]layer.DirEntry, 0, fileCount)
	inodes := make([]layer.ExportedInode, 0, fileCount+1)
	for i := range fileCount {
		ino := layer.Ino(i + 2)
		entries = append(entries, layer.DirEntry{
			Name: fmt.Sprintf("f_%05d", i),
			Ino:  ino,
			Kind: layer.KindRegular,
		})
	}
	inodes = append(inodes, layer.ExportedInode{
		Attr: layer.Attr{
			Ino: layer.RootIno, Kind: layer.KindDir, Mode: 0o755, Nlink: 2,
			Atime: now, Mtime: now, Ctime: now,
		},
		ParentIno: layer.RootIno,
		Entries:   entries,
	})
	for i := range fileCount {
		ino := layer.Ino(i + 2)
		inodes = append(inodes, layer.ExportedInode{
			Attr: layer.Attr{
				Ino: ino, Kind: layer.KindRegular, Mode: 0o644, Nlink: 1,
				Atime: now, Mtime: now, Ctime: now,
			},
			ParentIno: layer.RootIno,
			Extents:   []layer.FileExtent{},
		})
	}

	bundle, err := ext4meta.SynthesizeBundle(inodes, 16<<20)
	if err != nil {
		t.Fatalf("SynthesizeBundle with tight quota failed: %v", err)
	}
	if bundle.DiskSizeBytes < 256<<20 {
		t.Fatalf("expected auto-expanded DiskSizeBytes >= 256MiB, got %d", bundle.DiskSizeBytes)
	}
	if bundle.DiskSizeBytes%ext4meta.DiskSizeAlignment != 0 {
		t.Fatalf("DiskSizeBytes %d not 128MiB aligned", bundle.DiskSizeBytes)
	}

	imgPath := materializeImage(t, bundle, nil)
	runFsck(t, imgPath)
}

func TestCodecRoundTripAndCorruption(t *testing.T) {
	inodes, _ := buildRichInodes()

	rawCompressed, rawBytes, err := ext4meta.EncodeRawTree(inodes)
	if err != nil {
		t.Fatalf("EncodeRawTree: %v", err)
	}
	if rawBytes <= 0 || len(rawCompressed) == 0 {
		t.Fatalf("unexpected raw sizes: raw=%d compressed=%d", rawBytes, len(rawCompressed))
	}
	decodedInodes, err := ext4meta.DecodeRawTree(bytes.NewReader(rawCompressed))
	if err != nil {
		t.Fatalf("DecodeRawTree: %v", err)
	}
	if !reflect.DeepEqual(decodedInodes, inodes) {
		t.Fatalf("DecodeRawTree mismatch")
	}

	bundle, err := ext4meta.SynthesizeBundle(inodes, 128<<20)
	if err != nil {
		t.Fatalf("SynthesizeBundle: %v", err)
	}
	ext4Compressed, ext4Bytes, err := ext4meta.EncodeExt4Bundle(bundle)
	if err != nil {
		t.Fatalf("EncodeExt4Bundle: %v", err)
	}
	if ext4Bytes <= 0 || len(ext4Compressed) == 0 {
		t.Fatalf("unexpected ext4 sizes: raw=%d compressed=%d", ext4Bytes, len(ext4Compressed))
	}
	decodedBundle, err := ext4meta.DecodeExt4Bundle(bytes.NewReader(ext4Compressed))
	if err != nil {
		t.Fatalf("DecodeExt4Bundle: %v", err)
	}
	if !reflect.DeepEqual(decodedBundle, bundle) {
		t.Fatalf("DecodeExt4Bundle mismatch")
	}

	if _, err := ext4meta.DecodeRawTree(bytes.NewReader([]byte("corrupt"))); err == nil {
		t.Fatalf("expected error decoding corrupt raw tree")
	}
	if _, err := ext4meta.DecodeExt4Bundle(bytes.NewReader(rawCompressed)); err == nil {
		t.Fatalf("expected magic mismatch decoding raw tree as ext4 bundle")
	}
}

func TestFeatureCompatDirIndexAndHTreeParseDirBlock(t *testing.T) {
	inodes, _ := buildRichInodes()
	bundle, err := ext4meta.SynthesizeBundle(inodes, 128<<20)
	if err != nil {
		t.Fatalf("SynthesizeBundle: %v", err)
	}

	var blk0 []byte
	for _, mb := range bundle.MetaBlocks {
		if mb.LBA == 0 {
			blk0 = mb.Data
			break
		}
	}
	if len(blk0) < ext4meta.SuperblockOffset+ext4meta.SuperblockSize {
		t.Fatalf("missing superblock LBA 0")
	}
	sb, err := ext4meta.DecodeSuperblock(blk0[ext4meta.SuperblockOffset : ext4meta.SuperblockOffset+ext4meta.SuperblockSize])
	if err != nil {
		t.Fatalf("DecodeSuperblock: %v", err)
	}
	if sb.FeatureCompat&ext4meta.FeatureCompatDirIndex == 0 {
		t.Fatalf("FeatureCompatDirIndex (0x%x) not set in superblock FeatureCompat=0x%x", ext4meta.FeatureCompatDirIndex, sb.FeatureCompat)
	}

	dxRoot := make([]byte, ext4meta.BlockSize)
	binary.LittleEndian.PutUint32(dxRoot[0:4], 12)
	binary.LittleEndian.PutUint16(dxRoot[4:6], 12)
	dxRoot[6] = 1
	dxRoot[7] = ext4meta.FTDir
	dxRoot[8] = '.'
	binary.LittleEndian.PutUint32(dxRoot[12:16], ext4meta.RootIno)
	binary.LittleEndian.PutUint16(dxRoot[16:18], ext4meta.BlockSize-12)
	dxRoot[18] = 2
	dxRoot[19] = ext4meta.FTDir
	copy(dxRoot[20:22], "..")
	for i := 24; i < 128; i++ {
		dxRoot[i] = byte(i)
	}
	rootEntries, err := ext4meta.ParseDirBlock(dxRoot)
	if err != nil {
		t.Fatalf("ParseDirBlock(dx_root): %v", err)
	}
	if len(rootEntries) != 2 || rootEntries[0].Name != "." || rootEntries[1].Name != ".." {
		t.Fatalf("unexpected dx_root entries: %+v", rootEntries)
	}

	dxNode := make([]byte, ext4meta.BlockSize)
	binary.LittleEndian.PutUint32(dxNode[0:4], 0)
	binary.LittleEndian.PutUint16(dxNode[4:6], ext4meta.BlockSize)
	for i := 8; i < 256; i++ {
		dxNode[i] = byte(0xA5 ^ i)
	}
	nodeEntries, err := ext4meta.ParseDirBlock(dxNode)
	if err != nil {
		t.Fatalf("ParseDirBlock(dx_node): %v", err)
	}
	if len(nodeEntries) != 0 {
		t.Fatalf("expected 0 entries from dx_node, got %+v", nodeEntries)
	}
}

func TestManifestExt4LeavesAndCodecRoundTrip(t *testing.T) {
	inodes, _ := buildRichInodes()
	bundle, err := ext4meta.SynthesizeBundle(inodes, 128<<20)
	if err != nil {
		t.Fatalf("SynthesizeBundle: %v", err)
	}

	byPath := bundle.BaseManifest.ByPath()

	small := byPath["/small.txt"]
	if small == nil || len(small.Ext4Leaves) == 0 {
		t.Fatalf("expected non-empty Ext4Leaves for /small.txt, got %+v", small)
	}
	var smallBlocks uint32
	for _, lf := range small.Ext4Leaves {
		if lf.PhysicalBlock == 0 || lf.Length == 0 || lf.Unwritten {
			t.Fatalf("unexpected leaf in /small.txt: %+v", lf)
		}
		smallBlocks += uint32(lf.Length)
	}
	if smallBlocks != 4 || small.Ext4Leaves[0].LogicalBlock != 0 {
		t.Fatalf("/small.txt Ext4Leaves = %+v, want 4 blocks starting at logical 0", small.Ext4Leaves)
	}

	sparse := byPath["/sparse_multi.bin"]
	if sparse == nil || len(sparse.Ext4Leaves) != 10 {
		t.Fatalf("expected 10 Ext4Leaves for /sparse_multi.bin, got %+v", sparse)
	}
	for i, lf := range sparse.Ext4Leaves {
		if lf.LogicalBlock != uint32(i*2) || lf.Length != 1 || lf.PhysicalBlock == 0 || lf.Unwritten {
			t.Fatalf("/sparse_multi.bin leaf[%d] = %+v, want logical=%d len=1 phys>0 unwritten=false", i, lf, i*2)
		}
	}

	subblock := byPath["/subblock.bin"]
	if subblock == nil || len(subblock.Ext4Leaves) != 1 {
		t.Fatalf("expected 1 Ext4Leaf for /subblock.bin, got %+v", subblock)
	}
	if subblock.Ext4Leaves[0].LogicalBlock != 0 || subblock.Ext4Leaves[0].Length != 1 || subblock.Ext4Leaves[0].PhysicalBlock == 0 {
		t.Fatalf("unexpected /subblock.bin leaf: %+v", subblock.Ext4Leaves[0])
	}

	for _, p := range []string{"/", "/bigdir", "/empty.txt", "/fast.lnk", "/slow.lnk", "/null.chr", "/disk.blk", "/pipe.fifo", "/ipc.sock"} {
		e := byPath[p]
		if e == nil {
			t.Fatalf("missing manifest entry for %s", p)
		}
		if len(e.Ext4Leaves) != 0 {
			t.Fatalf("expected empty Ext4Leaves for %s, got %+v", p, e.Ext4Leaves)
		}
	}

	emptyJSON, err := json.Marshal(byPath["/empty.txt"])
	if err != nil {
		t.Fatalf("json.Marshal(/empty.txt): %v", err)
	}
	if strings.Contains(string(emptyJSON), `"Ext4Leaves"`) {
		t.Fatalf("expected Ext4Leaves omitted in JSON for empty file, got %s", string(emptyJSON))
	}
	smallJSON, err := json.Marshal(small)
	if err != nil {
		t.Fatalf("json.Marshal(/small.txt): %v", err)
	}
	if !strings.Contains(string(smallJSON), `"Ext4Leaves"`) {
		t.Fatalf("expected Ext4Leaves present in JSON for /small.txt, got %s", string(smallJSON))
	}

	sparse.Ext4Leaves = append(sparse.Ext4Leaves, ext4meta.ExtentLeaf{
		LogicalBlock:  42,
		Length:        7,
		Unwritten:     true,
		PhysicalBlock: 1<<33 + 99,
	})
	compressed, _, err := ext4meta.EncodeExt4Bundle(bundle)
	if err != nil {
		t.Fatalf("EncodeExt4Bundle: %v", err)
	}
	decoded, err := ext4meta.DecodeExt4Bundle(bytes.NewReader(compressed))
	if err != nil {
		t.Fatalf("DecodeExt4Bundle: %v", err)
	}
	if !reflect.DeepEqual(decoded, bundle) {
		t.Fatalf("DecodeExt4Bundle round-trip mismatch")
	}
	decodedSparse := decoded.BaseManifest.ByPath()["/sparse_multi.bin"]
	if !reflect.DeepEqual(decodedSparse.Ext4Leaves, sparse.Ext4Leaves) {
		t.Fatalf("decoded /sparse_multi.bin Ext4Leaves = %+v, want %+v", decodedSparse.Ext4Leaves, sparse.Ext4Leaves)
	}
}
