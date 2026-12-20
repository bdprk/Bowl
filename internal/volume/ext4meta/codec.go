package ext4meta

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"fmt"
	"io"
	"math"
	"slices"
	"sync"
	"time"

	"github.com/klauspost/compress/zstd"
	"github.com/starsrc/bowl/internal/layer"
	"github.com/starsrc/bowl/internal/objectstore"
)

const (
	codecVersion uint8 = 1

	maxCodecSliceCount = 1 << 24
	maxCodecStringLen  = 1 << 20
)

var (
	rawTreeMagic    = [4]byte{'B', 'R', 'A', 'W'}
	ext4BundleMagic = [4]byte{'B', 'E', 'X', '4'}

	zstdEncOnce sync.Once
	zstdEnc     *zstd.Encoder
	zstdEncErr  error
)

func getZstdEncoder() (*zstd.Encoder, error) {
	zstdEncOnce.Do(func() {
		zstdEnc, zstdEncErr = zstd.NewWriter(nil, zstd.WithEncoderLevel(zstd.SpeedDefault))
	})
	return zstdEnc, zstdEncErr
}

func EncodeRawTree(inodes []layer.ExportedInode) ([]byte, int64, error) {
	var buf bytes.Buffer
	buf.Write(rawTreeMagic[:])
	buf.WriteByte(codecVersion)
	writeUvarint(&buf, uint64(len(inodes)))

	for i := range inodes {
		writeExportedInode(&buf, &inodes[i])
	}

	raw := buf.Bytes()
	enc, err := getZstdEncoder()
	if err != nil {
		return nil, 0, fmt.Errorf("ext4meta: init zstd encoder: %w", err)
	}
	compressed := enc.EncodeAll(raw, make([]byte, 0, len(raw)/2))
	return compressed, int64(len(raw)), nil
}

func DecodeRawTree(r io.Reader) ([]layer.ExportedInode, error) {
	if r == nil {
		return nil, fmt.Errorf("%w: nil reader", ErrInvalidFormat)
	}
	dec, err := zstd.NewReader(r)
	if err != nil {
		return nil, fmt.Errorf("%w: init zstd decoder: %w", ErrInvalidFormat, err)
	}
	defer dec.Close()

	br := bufio.NewReader(dec)
	if err := readMagicAndVersion(br, rawTreeMagic); err != nil {
		return nil, err
	}
	count, err := readCount(br)
	if err != nil {
		return nil, err
	}

	out := make([]layer.ExportedInode, count)
	for i := range count {
		ino, err := readExportedInode(br)
		if err != nil {
			return nil, err
		}
		out[i] = ino
	}
	return out, nil
}

func EncodeExt4Bundle(bundle *Bundle) ([]byte, int64, error) {
	if bundle == nil {
		return nil, 0, fmt.Errorf("%w: nil bundle", ErrInvalidFormat)
	}
	var buf bytes.Buffer
	buf.Write(ext4BundleMagic[:])
	buf.WriteByte(codecVersion)
	writeVarint(&buf, bundle.DiskSizeBytes)
	writeUvarint(&buf, uint64(bundle.BlockSize))

	writeUvarint(&buf, uint64(len(bundle.MetaBlocks)))
	for _, mb := range bundle.MetaBlocks {
		if len(mb.Data) != int(bundle.BlockSize) {
			return nil, 0, fmt.Errorf("%w: meta block %d length %d != block size %d", ErrInvalidFormat, mb.LBA, len(mb.Data), bundle.BlockSize)
		}
		writeUvarint(&buf, mb.LBA)
		buf.Write(mb.Data)
	}

	writeUvarint(&buf, uint64(len(bundle.DataRuns)))
	for _, dr := range bundle.DataRuns {
		writeUvarint(&buf, dr.StartLBA)
		writeUvarint(&buf, dr.BlockCount)
		writeFileExtent(&buf, dr.Extent)
		writeUvarint(&buf, dr.ValidBytes)
		writeUvarint(&buf, uint64(dr.BlockOffset))
	}

	writeUvarint(&buf, uint64(len(bundle.BaseManifest.Entries)))
	for i := range bundle.BaseManifest.Entries {
		e := &bundle.BaseManifest.Entries[i]
		writeUvarint(&buf, uint64(e.Ext4Ino))
		writeUvarint(&buf, uint64(e.LayerIno))
		writeAttr(&buf, e.Attr)
		writeUvarint(&buf, uint64(e.ParentIno))
		writeString(&buf, e.SymlinkTarget)
		writeXattrs(&buf, e.Xattrs)
		writeFileExtents(&buf, e.Extents)
		writeExtentLeaves(&buf, e.Ext4Leaves)
		writeDirEntries(&buf, e.Entries)
		writeUvarint(&buf, uint64(len(e.Paths)))
		for _, p := range e.Paths {
			writeString(&buf, p)
		}
	}

	raw := buf.Bytes()
	enc, err := getZstdEncoder()
	if err != nil {
		return nil, 0, fmt.Errorf("ext4meta: init zstd encoder: %w", err)
	}
	compressed := enc.EncodeAll(raw, make([]byte, 0, len(raw)/4))
	return compressed, int64(len(raw)), nil
}

func DecodeExt4Bundle(r io.Reader) (*Bundle, error) {
	if r == nil {
		return nil, fmt.Errorf("%w: nil reader", ErrInvalidFormat)
	}
	dec, err := zstd.NewReader(r)
	if err != nil {
		return nil, fmt.Errorf("%w: init zstd decoder: %w", ErrInvalidFormat, err)
	}
	defer dec.Close()

	br := bufio.NewReader(dec)
	if err := readMagicAndVersion(br, ext4BundleMagic); err != nil {
		return nil, err
	}
	diskSize, err := binary.ReadVarint(br)
	if err != nil || diskSize <= 0 {
		return nil, fmt.Errorf("%w: invalid disk size", ErrInvalidFormat)
	}
	blockSize64, err := binary.ReadUvarint(br)
	if err != nil || blockSize64 != BlockSize {
		return nil, fmt.Errorf("%w: invalid block size %d", ErrInvalidFormat, blockSize64)
	}

	metaCount, err := readCount(br)
	if err != nil {
		return nil, err
	}
	metaBlocks := make([]MetaBlock, metaCount)
	for i := range metaCount {
		lba, err := binary.ReadUvarint(br)
		if err != nil {
			return nil, fmt.Errorf("%w: read meta block lba: %w", ErrInvalidFormat, err)
		}
		data := make([]byte, blockSize64)
		if _, err := io.ReadFull(br, data); err != nil {
			return nil, fmt.Errorf("%w: read meta block data: %w", ErrInvalidFormat, err)
		}
		metaBlocks[i] = MetaBlock{LBA: lba, Data: data}
	}

	runCount, err := readCount(br)
	if err != nil {
		return nil, err
	}
	dataRuns := make([]DataRun, runCount)
	for i := range runCount {
		startLBA, err := binary.ReadUvarint(br)
		if err != nil {
			return nil, fmt.Errorf("%w: read data run lba: %w", ErrInvalidFormat, err)
		}
		blockCount, err := binary.ReadUvarint(br)
		if err != nil {
			return nil, fmt.Errorf("%w: read data run block count: %w", ErrInvalidFormat, err)
		}
		ext, err := readFileExtent(br)
		if err != nil {
			return nil, err
		}
		validBytes, err := binary.ReadUvarint(br)
		if err != nil {
			return nil, fmt.Errorf("%w: read data run valid bytes: %w", ErrInvalidFormat, err)
		}
		blkOff, err := binary.ReadUvarint(br)
		if err != nil || blkOff >= BlockSize {
			return nil, fmt.Errorf("%w: invalid data run block offset", ErrInvalidFormat)
		}
		dataRuns[i] = DataRun{
			StartLBA:    startLBA,
			BlockCount:  blockCount,
			Extent:      ext,
			ValidBytes:  validBytes,
			BlockOffset: uint32(blkOff),
		}
	}

	manifestCount, err := readCount(br)
	if err != nil {
		return nil, err
	}
	manifestEntries := make([]ManifestEntry, manifestCount)
	for i := range manifestCount {
		ext4Ino, err := binary.ReadUvarint(br)
		if err != nil {
			return nil, fmt.Errorf("%w: read manifest ext4 ino: %w", ErrInvalidFormat, err)
		}
		layerIno, err := binary.ReadUvarint(br)
		if err != nil {
			return nil, fmt.Errorf("%w: read manifest layer ino: %w", ErrInvalidFormat, err)
		}
		attr, err := readAttr(br)
		if err != nil {
			return nil, err
		}
		parentIno, err := binary.ReadUvarint(br)
		if err != nil {
			return nil, fmt.Errorf("%w: read manifest parent ino: %w", ErrInvalidFormat, err)
		}
		symlinkTarget, err := readString(br)
		if err != nil {
			return nil, err
		}
		xattrs, err := readXattrs(br)
		if err != nil {
			return nil, err
		}
		extents, err := readFileExtents(br, attr.Kind == layer.KindRegular)
		if err != nil {
			return nil, err
		}
		ext4Leaves, err := readExtentLeaves(br)
		if err != nil {
			return nil, err
		}
		entries, err := readDirEntries(br, attr.Kind == layer.KindDir)
		if err != nil {
			return nil, err
		}
		pathCount, err := readCount(br)
		if err != nil {
			return nil, err
		}
		var paths []string
		if pathCount > 0 {
			paths = make([]string, pathCount)
			for j := range pathCount {
				p, err := readString(br)
				if err != nil {
					return nil, err
				}
				paths[j] = p
			}
		}
		manifestEntries[i] = ManifestEntry{
			Ext4Ino:       uint32(ext4Ino),
			LayerIno:      layer.Ino(layerIno),
			Attr:          attr,
			ParentIno:     layer.Ino(parentIno),
			SymlinkTarget: symlinkTarget,
			Xattrs:        xattrs,
			Extents:       extents,
			Ext4Leaves:    ext4Leaves,
			Entries:       entries,
			Paths:         paths,
		}
	}

	return &Bundle{
		DiskSizeBytes: diskSize,
		BlockSize:     uint32(blockSize64),
		MetaBlocks:    metaBlocks,
		DataRuns:      dataRuns,
		BaseManifest: BaseManifest{
			Entries: manifestEntries,
		},
	}, nil
}

func writeUvarint(buf *bytes.Buffer, v uint64) {
	var tmp [binary.MaxVarintLen64]byte
	n := binary.PutUvarint(tmp[:], v)
	buf.Write(tmp[:n])
}

func writeVarint(buf *bytes.Buffer, v int64) {
	var tmp [binary.MaxVarintLen64]byte
	n := binary.PutVarint(tmp[:], v)
	buf.Write(tmp[:n])
}

func writeString(buf *bytes.Buffer, s string) {
	writeUvarint(buf, uint64(len(s)))
	buf.WriteString(s)
}

func writeBytes(buf *bytes.Buffer, b []byte) {
	writeUvarint(buf, uint64(len(b)))
	buf.Write(b)
}

func writeAttr(buf *bytes.Buffer, a layer.Attr) {
	writeUvarint(buf, uint64(a.Ino))
	buf.WriteByte(byte(a.Kind))
	writeUvarint(buf, uint64(a.Mode))
	writeUvarint(buf, uint64(a.UID))
	writeUvarint(buf, uint64(a.GID))
	writeUvarint(buf, uint64(a.Nlink))
	writeVarint(buf, a.Size)
	writeUvarint(buf, a.Rdev)
	writeVarint(buf, a.Atime.UTC().UnixNano())
	writeVarint(buf, a.Mtime.UTC().UnixNano())
	writeVarint(buf, a.Ctime.UTC().UnixNano())
}

func writeXattrs(buf *bytes.Buffer, xattrs map[string][]byte) {
	writeUvarint(buf, uint64(len(xattrs)))
	if len(xattrs) == 0 {
		return
	}
	keys := make([]string, 0, len(xattrs))
	for k := range xattrs {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	for _, k := range keys {
		writeString(buf, k)
		writeBytes(buf, xattrs[k])
	}
}

func writeFileExtent(buf *bytes.Buffer, ext layer.FileExtent) {
	writeVarint(buf, ext.FileOffset)
	writeVarint(buf, ext.Length)
	writeString(buf, string(ext.Key))
	writeVarint(buf, ext.ObjectOffset)
}

func writeFileExtents(buf *bytes.Buffer, extents []layer.FileExtent) {
	writeUvarint(buf, uint64(len(extents)))
	for _, ext := range extents {
		writeFileExtent(buf, ext)
	}
}

func writeExtentLeaves(buf *bytes.Buffer, leaves []ExtentLeaf) {
	writeUvarint(buf, uint64(len(leaves)))
	for _, lf := range leaves {
		writeUvarint(buf, uint64(lf.LogicalBlock))
		writeUvarint(buf, uint64(lf.Length))
		if lf.Unwritten {
			buf.WriteByte(1)
		} else {
			buf.WriteByte(0)
		}
		writeUvarint(buf, lf.PhysicalBlock)
	}
}

func writeDirEntries(buf *bytes.Buffer, entries []layer.DirEntry) {
	writeUvarint(buf, uint64(len(entries)))
	for _, e := range entries {
		writeString(buf, e.Name)
		writeUvarint(buf, uint64(e.Ino))
		buf.WriteByte(byte(e.Kind))
	}
}

func writeExportedInode(buf *bytes.Buffer, ino *layer.ExportedInode) {
	writeAttr(buf, ino.Attr)
	writeUvarint(buf, uint64(ino.ParentIno))
	writeString(buf, ino.SymlinkTarget)
	writeXattrs(buf, ino.Xattrs)
	writeFileExtents(buf, ino.Extents)
	writeDirEntries(buf, ino.Entries)
}

func readMagicAndVersion(br *bufio.Reader, want [4]byte) error {
	var hdr [5]byte
	if _, err := io.ReadFull(br, hdr[:]); err != nil {
		return fmt.Errorf("%w: read header: %w", ErrInvalidFormat, err)
	}
	if hdr[0] != want[0] || hdr[1] != want[1] || hdr[2] != want[2] || hdr[3] != want[3] {
		return fmt.Errorf("%w: magic mismatch", ErrInvalidFormat)
	}
	if hdr[4] != codecVersion {
		return fmt.Errorf("%w: unsupported codec version %d", ErrInvalidFormat, hdr[4])
	}
	return nil
}

func readCount(br *bufio.Reader) (int, error) {
	v, err := binary.ReadUvarint(br)
	if err != nil {
		return 0, fmt.Errorf("%w: read count: %w", ErrInvalidFormat, err)
	}
	if v > maxCodecSliceCount {
		return 0, fmt.Errorf("%w: count %d exceeds limit", ErrInvalidFormat, v)
	}
	return int(v), nil
}

func readString(br *bufio.Reader) (string, error) {
	n, err := binary.ReadUvarint(br)
	if err != nil {
		return "", fmt.Errorf("%w: read string len: %w", ErrInvalidFormat, err)
	}
	if n > maxCodecStringLen {
		return "", fmt.Errorf("%w: string length %d exceeds limit", ErrInvalidFormat, n)
	}
	if n == 0 {
		return "", nil
	}
	b := make([]byte, n)
	if _, err := io.ReadFull(br, b); err != nil {
		return "", fmt.Errorf("%w: read string bytes: %w", ErrInvalidFormat, err)
	}
	return string(b), nil
}

func readBytes(br *bufio.Reader) ([]byte, error) {
	n, err := binary.ReadUvarint(br)
	if err != nil {
		return nil, fmt.Errorf("%w: read bytes len: %w", ErrInvalidFormat, err)
	}
	if n > maxCodecStringLen {
		return nil, fmt.Errorf("%w: bytes length %d exceeds limit", ErrInvalidFormat, n)
	}
	b := make([]byte, n)
	if n > 0 {
		if _, err := io.ReadFull(br, b); err != nil {
			return nil, fmt.Errorf("%w: read bytes: %w", ErrInvalidFormat, err)
		}
	}
	return b, nil
}

func readAttr(br *bufio.Reader) (layer.Attr, error) {
	ino, err := binary.ReadUvarint(br)
	if err != nil {
		return layer.Attr{}, fmt.Errorf("%w: read ino: %w", ErrInvalidFormat, err)
	}
	kindByte, err := br.ReadByte()
	if err != nil {
		return layer.Attr{}, fmt.Errorf("%w: read kind: %w", ErrInvalidFormat, err)
	}
	mode, err := binary.ReadUvarint(br)
	if err != nil {
		return layer.Attr{}, fmt.Errorf("%w: read mode: %w", ErrInvalidFormat, err)
	}
	uid, err := binary.ReadUvarint(br)
	if err != nil {
		return layer.Attr{}, fmt.Errorf("%w: read uid: %w", ErrInvalidFormat, err)
	}
	gid, err := binary.ReadUvarint(br)
	if err != nil {
		return layer.Attr{}, fmt.Errorf("%w: read gid: %w", ErrInvalidFormat, err)
	}
	nlink, err := binary.ReadUvarint(br)
	if err != nil {
		return layer.Attr{}, fmt.Errorf("%w: read nlink: %w", ErrInvalidFormat, err)
	}
	size, err := binary.ReadVarint(br)
	if err != nil {
		return layer.Attr{}, fmt.Errorf("%w: read size: %w", ErrInvalidFormat, err)
	}
	rdev, err := binary.ReadUvarint(br)
	if err != nil {
		return layer.Attr{}, fmt.Errorf("%w: read rdev: %w", ErrInvalidFormat, err)
	}
	atimeNS, err := binary.ReadVarint(br)
	if err != nil {
		return layer.Attr{}, fmt.Errorf("%w: read atime: %w", ErrInvalidFormat, err)
	}
	mtimeNS, err := binary.ReadVarint(br)
	if err != nil {
		return layer.Attr{}, fmt.Errorf("%w: read mtime: %w", ErrInvalidFormat, err)
	}
	ctimeNS, err := binary.ReadVarint(br)
	if err != nil {
		return layer.Attr{}, fmt.Errorf("%w: read ctime: %w", ErrInvalidFormat, err)
	}
	return layer.Attr{
		Ino:   layer.Ino(ino),
		Kind:  layer.Kind(kindByte),
		Mode:  uint32(mode),
		UID:   uint32(uid),
		GID:   uint32(gid),
		Nlink: uint32(nlink),
		Size:  size,
		Rdev:  rdev,
		Atime: time.Unix(0, atimeNS).UTC(),
		Mtime: time.Unix(0, mtimeNS).UTC(),
		Ctime: time.Unix(0, ctimeNS).UTC(),
	}, nil
}

func readXattrs(br *bufio.Reader) (map[string][]byte, error) {
	n, err := readCount(br)
	if err != nil {
		return nil, err
	}
	if n == 0 {
		return nil, nil
	}
	out := make(map[string][]byte, n)
	for range n {
		k, err := readString(br)
		if err != nil {
			return nil, err
		}
		v, err := readBytes(br)
		if err != nil {
			return nil, err
		}
		out[k] = v
	}
	return out, nil
}

func readFileExtent(br *bufio.Reader) (layer.FileExtent, error) {
	fileOff, err := binary.ReadVarint(br)
	if err != nil {
		return layer.FileExtent{}, fmt.Errorf("%w: read extent file_offset: %w", ErrInvalidFormat, err)
	}
	length, err := binary.ReadVarint(br)
	if err != nil {
		return layer.FileExtent{}, fmt.Errorf("%w: read extent length: %w", ErrInvalidFormat, err)
	}
	key, err := readString(br)
	if err != nil {
		return layer.FileExtent{}, err
	}
	objOff, err := binary.ReadVarint(br)
	if err != nil {
		return layer.FileExtent{}, fmt.Errorf("%w: read extent object_offset: %w", ErrInvalidFormat, err)
	}
	return layer.FileExtent{
		FileOffset:   fileOff,
		Length:       length,
		Key:          objectstore.ObjectKey(key),
		ObjectOffset: objOff,
	}, nil
}

func readFileExtents(br *bufio.Reader, nonNilEmpty bool) ([]layer.FileExtent, error) {
	n, err := readCount(br)
	if err != nil {
		return nil, err
	}
	if n == 0 {
		if nonNilEmpty {
			return []layer.FileExtent{}, nil
		}
		return nil, nil
	}
	out := make([]layer.FileExtent, n)
	for i := range n {
		ext, err := readFileExtent(br)
		if err != nil {
			return nil, err
		}
		out[i] = ext
	}
	return out, nil
}

func readExtentLeaves(br *bufio.Reader) ([]ExtentLeaf, error) {
	n, err := readCount(br)
	if err != nil {
		return nil, err
	}
	if n == 0 {
		return nil, nil
	}
	out := make([]ExtentLeaf, n)
	for i := range n {
		logicalBlk, err := binary.ReadUvarint(br)
		if err != nil {
			return nil, fmt.Errorf("%w: read extent leaf logical_block: %w", ErrInvalidFormat, err)
		}
		if logicalBlk > math.MaxUint32 {
			return nil, fmt.Errorf("%w: extent leaf logical_block %d overflows uint32", ErrInvalidFormat, logicalBlk)
		}
		length, err := binary.ReadUvarint(br)
		if err != nil {
			return nil, fmt.Errorf("%w: read extent leaf length: %w", ErrInvalidFormat, err)
		}
		if length > math.MaxUint16 {
			return nil, fmt.Errorf("%w: extent leaf length %d overflows uint16", ErrInvalidFormat, length)
		}
		unwrittenByte, err := br.ReadByte()
		if err != nil {
			return nil, fmt.Errorf("%w: read extent leaf unwritten: %w", ErrInvalidFormat, err)
		}
		if unwrittenByte > 1 {
			return nil, fmt.Errorf("%w: invalid extent leaf unwritten flag %d", ErrInvalidFormat, unwrittenByte)
		}
		physBlk, err := binary.ReadUvarint(br)
		if err != nil {
			return nil, fmt.Errorf("%w: read extent leaf physical_block: %w", ErrInvalidFormat, err)
		}
		out[i] = ExtentLeaf{
			LogicalBlock:  uint32(logicalBlk),
			Length:        uint16(length),
			Unwritten:     unwrittenByte == 1,
			PhysicalBlock: physBlk,
		}
	}
	return out, nil
}

func readDirEntries(br *bufio.Reader, nonNilEmpty bool) ([]layer.DirEntry, error) {
	n, err := readCount(br)
	if err != nil {
		return nil, err
	}
	if n == 0 {
		if nonNilEmpty {
			return []layer.DirEntry{}, nil
		}
		return nil, nil
	}
	out := make([]layer.DirEntry, n)
	for i := range n {
		name, err := readString(br)
		if err != nil {
			return nil, err
		}
		ino, err := binary.ReadUvarint(br)
		if err != nil {
			return nil, fmt.Errorf("%w: read dir entry ino: %w", ErrInvalidFormat, err)
		}
		kindByte, err := br.ReadByte()
		if err != nil {
			return nil, fmt.Errorf("%w: read dir entry kind: %w", ErrInvalidFormat, err)
		}
		out[i] = layer.DirEntry{
			Name: name,
			Ino:  layer.Ino(ino),
			Kind: layer.Kind(kindByte),
		}
	}
	return out, nil
}

func readExportedInode(br *bufio.Reader) (layer.ExportedInode, error) {
	attr, err := readAttr(br)
	if err != nil {
		return layer.ExportedInode{}, err
	}
	parentIno, err := binary.ReadUvarint(br)
	if err != nil {
		return layer.ExportedInode{}, fmt.Errorf("%w: read parent_ino: %w", ErrInvalidFormat, err)
	}
	symlinkTarget, err := readString(br)
	if err != nil {
		return layer.ExportedInode{}, err
	}
	xattrs, err := readXattrs(br)
	if err != nil {
		return layer.ExportedInode{}, err
	}
	extents, err := readFileExtents(br, attr.Kind == layer.KindRegular)
	if err != nil {
		return layer.ExportedInode{}, err
	}
	entries, err := readDirEntries(br, attr.Kind == layer.KindDir)
	if err != nil {
		return layer.ExportedInode{}, err
	}
	return layer.ExportedInode{
		Attr:          attr,
		ParentIno:     layer.Ino(parentIno),
		SymlinkTarget: symlinkTarget,
		Xattrs:        xattrs,
		Extents:       extents,
		Entries:       entries,
	}, nil
}
